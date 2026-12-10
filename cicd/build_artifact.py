"""
DataHub CI/CD - Artifact Builder

Responsibilities:
1. Identify the Git commit ID.
2. Collect Git-tracked application files.
3. Generate deployment manifest.
4. Create versioned ZIP artifact.
5. Generate SHA256 checksum.

This module does not connect to Databricks.
"""

import argparse
import hashlib
import json
import subprocess
import sys
import zipfile

from datetime import datetime, timezone
from pathlib import Path, PurePosixPath


# ============================================================
# DEFAULT CONFIGURATION
# ============================================================

ARTIFACT_NAME = "datahub_ingestion"

DEFAULT_SOURCE_DIRECTORY = "datahub_ingestion_framework"

DEFAULT_OUTPUT_DIRECTORY = "dist"


# ============================================================
# GIT UTILITIES
# ============================================================

def run_git(*args, cwd=None):
    """Execute a Git command."""

    result = subprocess.run(
        ["git", *args],
        cwd=cwd,
        capture_output=True,
        check=True
    )

    return result.stdout


def get_repository_root():
    """Identify the Git repository root."""

    return Path(
        run_git(
            "rev-parse",
            "--show-toplevel"
        ).decode("utf-8").strip()
    )


def get_commit_id(repository_root):
    """Identify the current Git commit."""

    return run_git(
        "rev-parse",
        "HEAD",
        cwd=repository_root
    ).decode("utf-8").strip()


# ============================================================
# APPLICATION FILE DISCOVERY
# ============================================================

def get_application_files(
    repository_root,
    source_directory,
    commit_id
):
    """Identify application files from the selected Git commit."""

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

    application_files = []

    for entry in output.split(b"\0"):

        if not entry:
            continue

        metadata, file_path = entry.split(b"\t", 1)

        mode, object_type, object_id = (
            metadata.decode("utf-8").split()
        )

        file_path = file_path.decode("utf-8")

        # Reject symbolic links and unsupported Git objects
        if object_type != "blob" or mode not in (
            "100644",
            "100755"
        ):
            raise ValueError(
                f"Unsupported application file: {file_path}"
            )

        # Remove application root from artifact paths
        relative_path = PurePosixPath(
            file_path
        ).relative_to(
            PurePosixPath(source_directory)
        )

        application_files.append({
            "source_path": file_path,
            "artifact_path": relative_path.as_posix(),
            "object_id": object_id
        })

    if not application_files:
        raise ValueError(
            f"No committed application files found "
            f"in {source_directory}"
        )

    return sorted(
        application_files,
        key=lambda item: item["artifact_path"]
    )


# ============================================================
# CHECKSUM UTILITIES
# ============================================================

def calculate_file_checksum(file_path):
    """Generate SHA256 checksum for a file."""

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:

        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):
            sha256.update(chunk)

    return sha256.hexdigest()


# ============================================================
# ARTIFACT GENERATION
# ============================================================

def build_artifact(
    repository_root,
    source_directory,
    output_directory
):
    """Generate a versioned application artifact."""

    commit_id = get_commit_id(repository_root)

    application_files = get_application_files(
        repository_root,
        source_directory,
        commit_id
    )

    output_directory.mkdir(
        parents=True,
        exist_ok=True
    )

    artifact_filename = (
        f"{ARTIFACT_NAME}_{commit_id}.zip"
    )

    artifact_path = (
        output_directory / artifact_filename
    )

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

    print("=" * 60)
    print("DataHub Artifact Generation")
    print("=" * 60)

    print(f"Git Commit ID    : {commit_id}")
    print(f"Source Directory : {source_directory}")
    print(f"Total Files      : {len(application_files)}")

    # Create ZIP deployment package
    with zipfile.ZipFile(
        artifact_path,
        mode="w",
        compression=zipfile.ZIP_DEFLATED
    ) as artifact:

        for file_info in application_files:

            # Read exact committed content from Git
            file_content = run_git(
                "cat-file",
                "blob",
                file_info["object_id"],
                cwd=repository_root
            )

            artifact_file_path = (
                f"application/{file_info['artifact_path']}"
            )

            artifact.writestr(
                artifact_file_path,
                file_content
            )

            manifest["files"].append({
                "path": artifact_file_path,
                "size_bytes": len(file_content),
                "sha256": hashlib.sha256(
                    file_content
                ).hexdigest()
            })

            print(
                f"PACKAGED: {artifact_file_path}"
            )

        # Add deployment manifest to ZIP
        artifact.writestr(
            "manifest.json",
            json.dumps(
                manifest,
                indent=4
            )
        )

    # Generate artifact checksum
    artifact_checksum = calculate_file_checksum(
        artifact_path
    )

    checksum_path = output_directory / (
        f"{artifact_filename}.sha256"
    )

    checksum_path.write_text(
        f"{artifact_checksum}  {artifact_filename}\n",
        encoding="utf-8"
    )

    print("=" * 60)
    print("Artifact Generation Summary")
    print("=" * 60)

    print("Status           : SUCCESS")
    print(f"Artifact         : {artifact_path}")
    print(f"Checksum File    : {checksum_path}")
    print(f"Git Commit ID    : {commit_id}")
    print(f"Total Files      : {len(application_files)}")
    print(f"SHA256           : {artifact_checksum}")
    print(
        f"Artifact Size    : "
        f"{artifact_path.stat().st_size} bytes"
    )

    print("=" * 60)

    return artifact_path


# ============================================================
# MAIN EXECUTION
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Build DataHub deployment artifact"
    )

    parser.add_argument(
        "--source",
        default=DEFAULT_SOURCE_DIRECTORY,
        help="Application source directory"
    )

    parser.add_argument(
        "--output",
        default=DEFAULT_OUTPUT_DIRECTORY,
        help="Artifact output directory"
    )

    args = parser.parse_args()

    try:

        repository_root = get_repository_root()

        source_directory = PurePosixPath(
            args.source.replace("\\", "/")
        )

        if (
            source_directory.is_absolute()
            or ".." in source_directory.parts
            or not source_directory.parts
            or ":" in source_directory.as_posix()
        ):
            raise ValueError(
                "Source must be a repository-relative directory"
            )

        output_directory = (
            repository_root / args.output
        )

        build_artifact(
            repository_root,
            source_directory.as_posix(),
            output_directory
        )

        return 0

    except Exception as error:

        print("=" * 60)
        print("Artifact Generation FAILED")
        print(f"Error Type : {type(error).__name__}")
        print(f"Error      : {error}")
        print("=" * 60)

        return 1


if __name__ == "__main__":

    sys.exit(main())