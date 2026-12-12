import argparse
import json
import os
import subprocess
import sys

from pathlib import Path, PurePosixPath


# ==========================================================
# CENTRALIZED CONFIGURATION
# ==========================================================

APPLICATION_SOURCE_DIR = os.getenv(
    "APPLICATION_SOURCE_DIR", ""
).strip().rstrip("/")


# ==========================================================
# GIT OPERATIONS
# ==========================================================

def run_git(*args):

    result = subprocess.run(
        ["git", *args],
        capture_output=True,
        check=True
    )

    return result.stdout.decode("utf-8")


def resolve_base_commit(base_commit):

    # Handle first push where GitHub provides an empty base SHA
    if base_commit and set(base_commit) == {"0"}:

        result = subprocess.run(
            ["git", "hash-object", "-w", "-t", "tree", "--stdin"],
            input=b"",
            capture_output=True,
            check=True
        )

        return result.stdout.decode("utf-8").strip()

    return base_commit


# ==========================================================
# CONFIGURATION VALIDATION
# ==========================================================

def validate_configuration():

    if not APPLICATION_SOURCE_DIR:
        raise ValueError(
            "APPLICATION_SOURCE_DIR environment variable is missing"
        )

    source_path = PurePosixPath(APPLICATION_SOURCE_DIR)

    if (
        source_path.is_absolute()
        or ".." in source_path.parts
        or not source_path.parts
        or "\\" in APPLICATION_SOURCE_DIR
        or ":" in APPLICATION_SOURCE_DIR
    ):
        raise ValueError(
            "APPLICATION_SOURCE_DIR must be a valid relative path"
        )


# ==========================================================
# FILE CLASSIFICATION
# ==========================================================

def classify_file(file_path):

    path = PurePosixPath(file_path)

    normalized_path = path.as_posix()

    if normalized_path.startswith((".github/", "cicd/")):
        return "CICD"

    if path.suffix.lower() in {".md", ".rst"}:
        return "DOCUMENTATION"

    if normalized_path.startswith("environments/"):
        return "CONFIGURATION"

    if "tests" in path.parts:
        return "TEST"

    if "configs" in path.parts:
        return "CONFIGURATION"

    if path.suffix.lower() in {".yaml", ".yml"}:
        return "CONFIGURATION"

    # Application directory is dynamically configured
    if normalized_path.startswith(
        f"{APPLICATION_SOURCE_DIR}/"
    ):
        return "APPLICATION"

    if path.suffix.lower() in {".py", ".sql"}:
        return "APPLICATION"

    return "OTHER"


# ==========================================================
# DETECT CHANGED FILES
# ==========================================================

def detect_changes(base_commit, head_commit):

    base_commit = resolve_base_commit(base_commit)

    output = run_git(
        "diff",
        "--name-status",
        "--find-renames",
        "-z",
        base_commit,
        head_commit,
        "--"
    )

    entries = output.split("\0")

    changes = []

    status_mapping = {
        "A": "ADDED",
        "M": "MODIFIED",
        "D": "DELETED",
        "R": "RENAMED",
        "C": "COPIED",
        "T": "TYPE_CHANGED"
    }

    index = 0

    while index < len(entries):

        status_code = entries[index]

        if not status_code:
            break

        index += 1

        change_type = status_code[0]

        status = status_mapping.get(
            change_type,
            "UNKNOWN"
        )

        # Renamed and copied files contain old and new paths
        if change_type in {"R", "C"}:

            old_file = entries[index]

            new_file = entries[index + 1]

            index += 2

            changes.append({
                "status": status,
                "file": new_file,
                "category": classify_file(new_file),
                "old_file": old_file,
                "old_category": classify_file(old_file)
            })

        else:

            file_path = entries[index]

            index += 1

            changes.append({
                "status": status,
                "file": file_path,
                "category": classify_file(file_path)
            })

    return changes


# ==========================================================
# GENERATE CHANGE SUMMARY
# ==========================================================

def generate_summary(base_commit, head_commit, changes):

    status_counts = {}

    category_counts = {}

    deployment_required = False

    deployment_categories = {
        "APPLICATION",
        "CONFIGURATION"
    }

    for change in changes:

        status = change["status"]

        category = change["category"]

        status_counts[status] = (
            status_counts.get(status, 0) + 1
        )

        category_counts[category] = (
            category_counts.get(category, 0) + 1
        )

        if (
            category in deployment_categories
            or change.get("old_category") in deployment_categories
        ):
            deployment_required = True

    return {
        "status": "SUCCESS",
        "application_source_directory": APPLICATION_SOURCE_DIR,
        "base_commit": base_commit,
        "head_commit": head_commit,
        "total_changed_files": len(changes),
        "status_counts": status_counts,
        "category_counts": category_counts,
        "deployment_required": deployment_required,
        "changes": changes
    }


# ==========================================================
# MAIN EXECUTION
# ==========================================================

def main():

    parser = argparse.ArgumentParser(
        description="DataHub Git Change Detection"
    )

    parser.add_argument("--base", required=True)

    parser.add_argument("--head", required=True)

    parser.add_argument(
        "--output",
        default="change_summary.json"
    )

    args = parser.parse_args()

    try:

        validate_configuration()

        base_commit = resolve_base_commit(args.base)

        changes = detect_changes(
            base_commit,
            args.head
        )

        summary = generate_summary(
            base_commit,
            args.head,
            changes
        )

        output_path = Path(args.output)

        output_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        output_path.write_text(
            json.dumps(summary, indent=4),
            encoding="utf-8"
        )

        print(json.dumps(summary, indent=4))

        print("\nChange detection completed successfully")

        return 0

    except Exception as error:

        print(
            f"Change detection failed: {error}",
            file=sys.stderr
        )

        return 1


if __name__ == "__main__":
    sys.exit(main())