import argparse
import json
import subprocess
from pathlib import Path


def run_git(*args):
    """Execute a Git command."""

    result = subprocess.run(
        ["git", *args],
        capture_output=True,
        check=True
    )

    return result.stdout.decode("utf-8")


def resolve_base_commit(base_commit):
    """Handle the first push of a new branch."""

    if base_commit and set(base_commit) == {"0"}:

        result = subprocess.run(
            ["git", "hash-object", "-w",
             "-t", "tree", "--stdin"],
            input=b"",
            capture_output=True,
            check=True
        )

        return result.stdout.decode("utf-8").strip()

    return base_commit


def classify_file(file_path):
    """Classify files based on their purpose."""

    path = Path(file_path)
    parts = path.parts
    extension = path.suffix.lower()

    if file_path.startswith((".github/", "cicd/")):
        return "CICD"

    if extension in {".md", ".rst"}:
        return "DOCUMENTATION"

    if file_path.startswith("environments/"):
        return "CONFIGURATION"

    if "tests" in parts:
        return "TEST"

    if "configs" in parts:
        return "CONFIGURATION"

    if extension in {".yaml", ".yml"}:
        return "CONFIGURATION"

    if file_path.startswith(
        "datahub_ingestion_framework/"
    ):
        return "APPLICATION"

    if extension in {".py", ".sql"}:
        return "APPLICATION"

    return "OTHER"


def detect_changes(base_commit, head_commit):
    """Identify added, modified, deleted and renamed files."""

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

    tokens = output.split("\0")

    if tokens[-1] == "":
        tokens.pop()

    changes = []
    index = 0

    status_mapping = {
        "A": "ADDED",
        "M": "MODIFIED",
        "D": "DELETED",
        "R": "RENAMED",
        "C": "COPIED",
        "T": "TYPE_CHANGED"
    }

    while index < len(tokens):

        status = tokens[index]
        index += 1

        old_path = tokens[index]
        index += 1

        file_path = old_path

        if status.startswith(("R", "C")):
            file_path = tokens[index]
            index += 1

        change = {
            "status": status_mapping.get(
                status[0], status
            ),
            "file": file_path,
            "category": classify_file(file_path)
        }

        if status.startswith(("R", "C")):
            change["old_file"] = old_path
            change["old_category"] = classify_file(
                old_path
            )

        changes.append(change)

    return changes


def generate_summary(changes):
    """Generate change detection statistics."""

    summary = {
        "total_changed_files": len(changes),
        "added": 0,
        "modified": 0,
        "deleted": 0,
        "renamed": 0,
        "copied": 0,
        "type_changed": 0,
        "categories": {},
        "deployment_required": False
    }

    for change in changes:

        status = change["status"].lower()
        category = change["category"]

        if status in summary:
            summary[status] += 1

        summary["categories"][category] = (
            summary["categories"].get(category, 0) + 1
        )

        affected_categories = {
            category,
            change.get("old_category")
        }

        if affected_categories.intersection(
            {"APPLICATION", "CONFIGURATION"}
        ):
            summary["deployment_required"] = True

    return summary


def main():
    """Main execution entry point."""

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

    changes = detect_changes(
        args.base,
        args.head
    )

    summary = generate_summary(changes)

    result = {
        "base_commit": args.base,
        "head_commit": args.head,
        "summary": summary,
        "changed_files": changes
    }

    print("=" * 70)
    print("DATAHUB CHANGE DETECTION")
    print("=" * 70)

    print(json.dumps(result, indent=4))

    with open(args.output, "w", encoding="utf-8") as file:
        json.dump(result, file, indent=4)

    print("=" * 70)
    print("Change detection completed successfully")
    print(f"Output file: {args.output}")
    print("=" * 70)


if __name__ == "__main__":
    main()