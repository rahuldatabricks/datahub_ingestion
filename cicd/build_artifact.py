import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import zipfile

from datetime import datetime, timezone
from pathlib import Path, PurePosixPath


# ==========================================================
# CENTRALIZED CONFIGURATION
# ==========================================================

ARTIFACT_NAME = os.getenv(
    "ARTIFACT_NAME", ""
).strip()

DEFAULT_SOURCE_DIRECTORY = os.getenv(
    "APPLICATION_SOURCE_DIR", ""
).strip()

DEFAULT_OUTPUT_DIRECTORY = os.getenv(
    "ARTIFACT_OUTPUT_DIR", ""
).strip()


# ==========================================================
# GIT OPERATIONS
# ==========================================================

def run_git(*args, cwd=None):

    result = subprocess.run(
        ["git", *args],
        cwd=cwd,
        capture_output=True,
        check=True
    )

    return result.stdout


def get_repository_root():

    output = run_git(
        "rev-parse",
        "--show-toplevel"
    )

    return Path(
        output.decode("utf-8").strip()
    )


def get_commit_id(repository_root):

    output = run_git(
        "rev-parse",
        "HEAD",
        cwd=repository_root
    )

    return output.decode("utf-8").strip()


# ==========================================================
# CONFIGURATION VALIDATION
# ==========================================================

def validate_relative_path(value, variable_name):

    if not value:
        raise ValueError(
            f"{variable_name} is missing"
        )

    path = PurePosixPath(value)

    if (
        path.is_absolute()
        or ".." in path.parts
        or not path.parts
        or "\\" in value
        or ":" in value
    ):
        raise ValueError(
            f"{variable_name} must be a valid relative path"
        )

    return path.as_posix()


def validate_configuration(source_directory, output_directory):

    if not ARTIFACT_NAME:
        raise ValueError(
            "ARTIFACT_NAME environment variable is missing"
        )

    if not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]*",
        ARTIFACT_NAME
    ):
        raise ValueError(
            "ARTIFACT_NAME contains invalid characters"
        )

    source_directory = validate_relative_path(
        source_directory,
        "APPLICATION_SOURCE_DIR"
    )

    output_directory = validate_relative_path(
        output_directory,
        "ARTIFACT_OUTPUT_DIR"
    )

    source_path = PurePosixPath(source_directory)

    output_path = PurePosixPath(output_directory)

    if (
        source_path == output_path
        or source_path in output_path.parents
        or output_path in source_path.parents
    ):
        raise ValueError(
            "Source and output directories must not overlap"
        )

    return source_directory, output_directory


# ==========================================================
# IDENTIFY COMMITTED APPLICATION FILES
# ==========================================================

def get_application_files(
    repository_root,
    source_directory,
    commit_id
):

    output = run_git(
        "ls-tree",
        "-r",
        "-z",
        "--full-tree",
        commit_id,
        "--",
        source_directory,
        cwd=repository_root
    )

    entries = output.split(b"\0")

    application_files = []

    source_path = PurePosixPath(source_directory)

    for entry in entries:

        if not entry:
            continue

        metadata, file_path = entry.split(b"\t", 1)

        mode, object_type, object_id = (
            metadata.decode("utf-8").split()
        )

        file_path = file_path.decode("utf-8")

        # Reject symlinks and Git submodules
        if (
            mode not in {"100644", "100755"}
            or object_type != "blob"
        ):
            raise ValueError(
                f"Unsupported Git object: {file_path}"
            )

        relative_path = PurePosixPath(
            file_path
        ).relative_to(source_path)

        artifact_path = (
            f"application/{relative_path.as_posix()}"
        )

        application_files.append({
            "source_path": file_path,
            "artifact_path": artifact_path,
            "object_id": object_id
        })

    application_files.sort(
        key=lambda item: item["artifact_path"]
    )

    if not application_files:
        raise ValueError(
            f"No committed application files found in "
            f"{source_directory}"
        )

    return application_files


# ==========================================================
# CALCULATE SHA256 CHECKSUM
# ==========================================================

def calculate_checksum(content):

    return hashlib.sha256(content).hexdigest()


# ==========================================================
# BUILD DEPLOYMENT ARTIFACT
# ==========================================================

def build_artifact(
    repository_root,
    source_directory,
    output_directory
):

    commit_id = get_commit_id(repository_root)

    application_files = get_application_files(
        repository_root,
        source_directory,
        commit_id
    )

    output_path = repository_root / output_directory

    output_path.mkdir(
        parents=True,
        exist_ok=True
    )

    artifact_filename = (
        f"{ARTIFACT_NAME}_{commit_id}.zip"
    )

    artifact_path = output_path / artifact_filename

    manifest = {
        "artifact_name": ARTIFACT_NAME,
        "artifact_version": commit_id,
        "git_commit_id": commit_id,
        "build_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "source_directory": source_directory,
        "total_files": len(application_files),
        "files": []
    }

    # Generate ZIP using exact committed Git file contents
    with zipfile.ZipFile(
        artifact_path,
        mode="w",
        compression=zipfile.ZIP_DEFLATED
    ) as artifact:

        for application_file in application_files:

            file_content = run_git(
                "cat-file",
                "blob",
                application_file["object_id"],
                cwd=repository_root
            )

            artifact.write if False else None

            artifact.writestr(
                application_file["artifact_path"],
                file_content
            )

            manifest["files"].append({
                "path": application_file["artifact_path"],
                "size_bytes": len(file_content),
                "sha256": calculate_checksum(file_content)
            })

            print(
                f"PACKAGED: "
                f"{application_file['source_path']}"
            )

        # Include manifest inside deployment artifact
        artifact.writestr(
            "manifest.json",
            json.dumps(manifest, indent=4)
        )

    # Generate checksum for complete ZIP artifact
    artifact_checksum = calculate_checksum(
        artifact_path.read_bytes()
    )

    checksum_path = Path(
        f"{artifact_path}.sha256"
    )

    checksum_path.write_text(
        f"{artifact_checksum}  {artifact_filename}\n",
        encoding="utf-8"
    )

    return {
        "status": "SUCCESS",
        "artifact_name": ARTIFACT_NAME,
        "git_commit_id": commit_id,
        "source_directory": source_directory,
        "total_files": len(application_files),
        "artifact_path": str(artifact_path),
        "checksum_path": str(checksum_path),
        "artifact_size_bytes": artifact_path.stat().st_size,
        "sha256": artifact_checksum
    }


# ==========================================================
# MAIN EXECUTION
# ==========================================================

def main():

    parser = argparse.ArgumentParser(
        description="DataHub Deployment Artifact Builder"
    )

    parser.add_argument(
        "--source",
        default=DEFAULT_SOURCE_DIRECTORY
    )

    parser.add_argument(
        "--output",
        default=DEFAULT_OUTPUT_DIRECTORY
    )

    args = parser.parse_args()

    try:

        source_directory, output_directory = (
            validate_configuration(
                args.source,
                args.output
            )
        )

        repository_root = get_repository_root()

        print("=" * 60)
        print("BUILDING DEPLOYMENT ARTIFACT")
        print("=" * 60)

        print(f"Artifact Name     : {ARTIFACT_NAME}")
        print(f"Source Directory  : {source_directory}")
        print(f"Output Directory  : {output_directory}")

        summary = build_artifact(
            repository_root,
            source_directory,
            output_directory
        )

        print("=" * 60)
        print("ARTIFACT BUILD SUMMARY")
        print("=" * 60)

        print(json.dumps(summary, indent=4))

        print("\nArtifact generation completed successfully")

        return 0

    except Exception as error:

        print(
            f"Artifact generation failed: {error}",
            file=sys.stderr
        )

        return 1


if __name__ == "__main__":
    sys.exit(main())