"""
DataHub CI/CD - Workspace Deployment

Responsibilities:
1. Validate artifact checksum.
2. Validate deployment manifest.
3. Validate individual application files.
4. Connect to Databricks workspace.
5. Create workspace directories.
6. Upload application files.
7. Verify deployment.
8. Generate deployment summary.
"""

import argparse
import hashlib
import io
import json
import os
import sys
import zipfile

from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import ImportFormat


# ============================================================
# CHECKSUM VALIDATION
# ============================================================

def calculate_checksum(content):
    """Calculate SHA256 checksum."""

    return hashlib.sha256(content).hexdigest()


def validate_artifact_checksum(artifact_path):
    """Validate complete ZIP artifact checksum."""

    checksum_path = Path(
        str(artifact_path) + ".sha256"
    )

    if not artifact_path.is_file():
        raise FileNotFoundError(
            "Deployment artifact not found"
        )

    if not checksum_path.is_file():
        raise FileNotFoundError(
            "Artifact checksum file not found"
        )

    expected_checksum = checksum_path.read_text(
        encoding="utf-8"
    ).strip().split()[0]

    actual_checksum = calculate_checksum(
        artifact_path.read_bytes()
    )

    if expected_checksum != actual_checksum:
        raise ValueError(
            "Artifact checksum validation failed"
        )

    print("Artifact checksum validation: PASSED")


# ============================================================
# ARTIFACT MANIFEST VALIDATION
# ============================================================

def validate_manifest(artifact):
    """Validate manifest and individual application files."""

    manifest = json.loads(
        artifact.read("manifest.json")
    )

    files = manifest["files"]

    if not files:
        raise ValueError(
            "Artifact contains no application files"
        )

    if manifest["total_files"] != len(files):
        raise ValueError(
            "Manifest file count mismatch"
        )

    archive_names = artifact.namelist()

    if len(archive_names) != len(set(archive_names)):
        raise ValueError(
            "Duplicate ZIP entries detected"
        )

    expected_paths = {"manifest.json"}

    for file_info in files:

        file_path = file_info["path"]

        relative_path = PurePosixPath(file_path)

        # Prevent unsafe deployment paths
        if (
            relative_path.is_absolute()
            or ".." in relative_path.parts
            or "\\" in file_path
            or ":" in file_path
            or not file_path.startswith("application/")
            or len(relative_path.parts) < 2
        ):
            raise ValueError(
                f"Invalid artifact path: {file_path}"
            )

        if file_path in expected_paths:
            raise ValueError(
                f"Duplicate manifest path: {file_path}"
            )

        expected_paths.add(file_path)

        file_content = artifact.read(file_path)

        if len(file_content) != file_info["size_bytes"]:
            raise ValueError(
                f"File size mismatch: {file_path}"
            )

        actual_checksum = calculate_checksum(
            file_content
        )

        if actual_checksum != file_info["sha256"]:
            raise ValueError(
                f"File checksum mismatch: {file_path}"
            )

    if set(archive_names) != expected_paths:
        raise ValueError(
            "Artifact contains unexpected files"
        )

    print("Manifest validation: PASSED")
    print("Individual file validation: PASSED")

    return manifest


# ============================================================
# DATABRICKS CONNECTIVITY
# ============================================================

def connect_databricks():
    """Connect using runtime environment credentials."""

    host = os.environ.get("DATABRICKS_HOST")
    token = os.environ.get("DATABRICKS_TOKEN")

    if not host:
        raise ValueError(
            "DATABRICKS_HOST is not configured"
        )

    if not token:
        raise ValueError(
            "DATABRICKS_TOKEN is not configured"
        )

    workspace = WorkspaceClient(
        host=host,
        token=token,
        auth_type="pat"
    )

    current_user = workspace.current_user.me()

    print("Databricks connectivity: SUCCESS")
    print(f"Authenticated user: {current_user.user_name}")

    return workspace


# ============================================================
# WORKSPACE DEPLOYMENT
# ============================================================

def deploy_application(
    workspace,
    artifact,
    manifest,
    deployment_path,
    deployment_summary
):
    """Upload application files to Databricks workspace."""

    workspace.workspace.mkdirs(deployment_path)

    created_directories = {deployment_path}
    deployed_paths = set()

    for file_info in manifest["files"]:

        artifact_file_path = file_info["path"]

        relative_path = PurePosixPath(
            artifact_file_path
        ).relative_to("application")

        target_path = (
            f"{deployment_path}/"
            f"{relative_path.as_posix()}"
        )

        file_content = artifact.read(
            artifact_file_path
        )

        # Databricks source notebooks contain this marker.
        # AUTO import can remove their file extension.
        is_notebook = (
            relative_path.suffix.lower() in
            {".py", ".sql", ".scala", ".r"}
            and b"Databricks notebook source"
            in file_content.splitlines()[0:1][0]
            if file_content.splitlines()[0:1]
            else False
        )

        if is_notebook:

            target_path = str(
                PurePosixPath(target_path).with_suffix("")
            )

            import_format = ImportFormat.AUTO

        elif relative_path.suffix.lower() == ".ipynb":

            target_path = str(
                PurePosixPath(target_path).with_suffix("")
            )

            import_format = ImportFormat.JUPYTER

        else:

            import_format = ImportFormat.RAW

        if target_path in deployed_paths:
            raise ValueError(
                f"Duplicate workspace path: {target_path}"
            )

        parent_directory = str(
            PurePosixPath(target_path).parent
        )

        if parent_directory not in created_directories:

            workspace.workspace.mkdirs(
                parent_directory
            )

            created_directories.add(
                parent_directory
            )

        # Upload or overwrite application file
        workspace.workspace.upload(
            path=target_path,
            content=io.BytesIO(file_content),
            format=import_format,
            overwrite=True
        )

        # Verify workspace object exists
        object_status = workspace.workspace.get_status(
            target_path
        )

        deployed_paths.add(target_path)

        deployment_summary["files"].append({
            "source": artifact_file_path,
            "target": target_path,
            "object_type": str(
                object_status.object_type
            ),
            "status": "SUCCESS"
        })

        deployment_summary["files_deployed"] += 1

        print(f"DEPLOYED: {target_path}")


# ============================================================
# DEPLOYMENT SUMMARY
# ============================================================

def save_deployment_summary(summary, output_path):

    output_path.write_text(
        json.dumps(summary, indent=4),
        encoding="utf-8"
    )

    print("=" * 60)
    print("DataHub Deployment Summary")
    print("=" * 60)

    print(f"Environment    : {summary['environment']}")
    print(f"Status         : {summary['status']}")
    print(f"Git Commit ID  : {summary['git_commit_id']}")
    print(f"Target Path    : {summary['deployment_path']}")
    print(f"Total Files    : {summary['total_files']}")
    print(f"Files Deployed : {summary['files_deployed']}")
    print(f"Summary File   : {output_path}")

    print("=" * 60)


# ============================================================
# MAIN EXECUTION
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Deploy DataHub application to Databricks"
    )

    parser.add_argument(
        "--artifact",
        required=True,
        help="Deployment ZIP artifact"
    )

    parser.add_argument(
        "--environment",
        required=True,
        choices=["DEV", "PROD"]
    )

    parser.add_argument(
        "--target-path",
        required=True,
        help="Databricks workspace deployment directory"
    )

    parser.add_argument(
        "--output",
        default="deployment_summary.json"
    )

    parser.add_argument(
        "--mode",
        choices=["PLAN", "APPLY"],
        default="PLAN"
    )

    args = parser.parse_args()

    artifact_path = Path(args.artifact)

    deployment_path = args.target_path.rstrip("/")

    summary = {
        "environment": args.environment,
        "mode": args.mode,
        "artifact": artifact_path.name,
        "git_commit_id": None,
        "deployment_path": deployment_path,
        "status": "STARTED",
        "total_files": 0,
        "files_deployed": 0,
        "start_time": datetime.now(
            timezone.utc
        ).isoformat(),
        "end_time": None,
        "error_message": None,
        "files": []
    }

    exit_code = 0

    try:

        if (
            not deployment_path.startswith(
                ("/Users/", "/Shared/")
            )
            or ".." in PurePosixPath(
                deployment_path
            ).parts
        ):
            raise ValueError(
                "Invalid workspace deployment directory"
            )

        print("=" * 60)
        print("DataHub Workspace Deployment")
        print("=" * 60)

        print(f"Environment : {args.environment}")
        print(f"Mode        : {args.mode}")
        print(f"Artifact    : {artifact_path}")
        print(f"Target Path : {deployment_path}")

        validate_artifact_checksum(
            artifact_path
        )

        with zipfile.ZipFile(
            artifact_path,
            mode="r"
        ) as artifact:

            manifest = validate_manifest(
                artifact
            )

            summary["git_commit_id"] = (
                manifest["git_commit_id"]
            )

            summary["total_files"] = (
                manifest["total_files"]
            )

            if args.mode == "PLAN":

                print("PLAN mode: No workspace changes")

                for file_info in manifest["files"]:

                    print(
                        f"PLANNED: {file_info['path']}"
                    )

                summary["status"] = "PLANNED"

            else:

                workspace = connect_databricks()

                deploy_application(
                    workspace,
                    artifact,
                    manifest,
                    deployment_path,
                    summary
                )

                summary["status"] = "SUCCESS"

    except Exception as error:

        summary["status"] = "FAILED"

        summary["error_message"] = type(error).__name__

        print("Deployment FAILED")
        print(f"Error type: {type(error).__name__}")

        exit_code = 1

    finally:

        summary["end_time"] = datetime.now(
            timezone.utc
        ).isoformat()

        save_deployment_summary(
            summary,
            Path(args.output)
        )

    return exit_code


if __name__ == "__main__":

    sys.exit(main())