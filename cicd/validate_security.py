import argparse
import fnmatch
import json
import subprocess
import sys
from pathlib import PurePosixPath


# ============================================================
# SECURITY CONFIGURATION
# ============================================================

# Files explicitly allowed by the filename security policy
ALLOWED_FILES = {
    ".env.example",
    ".env.sample",
    ".env.template"
}


# Restricted file patterns and associated security reasons
RESTRICTED_FILE_PATTERNS = {
    ".env": "Environment credential file",
    ".env.*": "Environment-specific credential file",
    ".databrickscfg": "Databricks credential configuration",
    "credentials.json": "Credential configuration file",
    "credentials*.json": "Potential credential file",
    "service-account*.json": "Service account credential file",
    "service_account*.json": "Service account credential file",
    "secrets.json": "Secret configuration file",
    "secrets.yaml": "Secret configuration file",
    "secrets.yml": "Secret configuration file",
    "secrets.toml": "Secret configuration file",
    "*.pem": "Potential private key or certificate",
    "*.key": "Potential private key file",
    "*.p12": "Certificate and private key storage",
    "*.pfx": "Certificate and private key storage",
    "*.jks": "Java keystore file",
    "*.keystore": "Keystore file",
    "id_rsa": "SSH private key",
    "id_dsa": "SSH private key",
    "id_ecdsa": "SSH private key",
    "id_ed25519": "SSH private key",
    "databricks_connect.py": "Local connection testing script"
}


# Restricted directory names
RESTRICTED_DIRECTORIES = {
    ".databricks": "Local Databricks configuration directory",
    ".aws": "AWS credential configuration directory",
    ".ssh": "SSH credential directory",
    ".azure": "Azure credential configuration directory",
    "credentials": "Credential storage directory",
    "secrets": "Secret storage directory"
}


# ============================================================
# GIT FILE DISCOVERY
# ============================================================

def get_tracked_files():
    """Retrieve all tracked files from the Git repository."""

    result = subprocess.run(
        ["git", "ls-files", "-z"],
        capture_output=True,
        check=True
    )

    files = result.stdout.decode(
        "utf-8",
        errors="surrogateescape"
    ).split("\0")

    return sorted(set(
        file_path
        for file_path in files
        if file_path
    ))


# ============================================================
# FILE SECURITY VALIDATION
# ============================================================

def validate_file(file_path):
    """Validate an individual file against security rules."""

    path = PurePosixPath(file_path)

    file_name = path.name.lower()

    directory_parts = [
        part.lower()
        for part in path.parts[:-1]
    ]

    # Check restricted directories first
    for directory in directory_parts:

        if directory in RESTRICTED_DIRECTORIES:

            return {
                "file": file_path,
                "rule": directory,
                "reason": RESTRICTED_DIRECTORIES[directory],
                "severity": "HIGH"
            }

    # Allow approved environment template filenames
    if file_name in ALLOWED_FILES:
        return None

    # Check restricted file patterns
    for pattern, reason in RESTRICTED_FILE_PATTERNS.items():

        if fnmatch.fnmatchcase(file_name, pattern):

            return {
                "file": file_path,
                "rule": pattern,
                "reason": reason,
                "severity": "HIGH"
            }

    # No security violation detected
    return None


# ============================================================
# REPOSITORY SECURITY VALIDATION
# ============================================================

def validate_repository():
    """Validate all tracked repository files."""

    tracked_files = get_tracked_files()

    violations = []

    for file_path in tracked_files:

        violation = validate_file(file_path)

        if violation:
            violations.append(violation)

    return tracked_files, violations


# ============================================================
# SECURITY SUMMARY
# ============================================================

def generate_summary(tracked_files, violations):
    """Generate the security validation summary."""

    total_files = len(tracked_files)
    failed_files = len(violations)

    return {
        "status": "FAILED" if violations else "SUCCESS",
        "total_files_scanned": total_files,
        "passed_files": total_files - failed_files,
        "failed_files": failed_files,
        "security_violations": failed_files
    }


# ============================================================
# MAIN EXECUTION
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="DataHub Repository Security Validation"
    )

    parser.add_argument(
        "--output",
        default="security_summary.json",
        help="Security validation output report"
    )

    args = parser.parse_args()

    print("=" * 70)
    print("DATAHUB SECURITY VALIDATION")
    print("=" * 70)

    try:

        # Retrieve and validate repository files
        tracked_files, violations = validate_repository()

        # Generate security statistics
        summary = generate_summary(
            tracked_files,
            violations
        )

        # Prepare final security report
        result = {
            "summary": summary,
            "violations": violations
        }

        # Display security report
        print(json.dumps(result, indent=4))

        # Save security report
        with open(
            args.output,
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(result, file, indent=4)

        print("=" * 70)
        print(f"Total files scanned : {summary['total_files_scanned']}")
        print(f"Passed files        : {summary['passed_files']}")
        print(f"Failed files        : {summary['failed_files']}")
        print(f"Output file         : {args.output}")
        print("=" * 70)

        # Fail CI if restricted files are detected
        if violations:

            print("SECURITY VALIDATION FAILED")
            print("Restricted files detected in repository")
            print("Remove restricted files before proceeding")

            sys.exit(1)

        # Successful security validation
        print("SECURITY VALIDATION SUCCESSFUL")

        sys.exit(0)

    except Exception as error:

        print("SECURITY VALIDATION EXECUTION FAILED")
        print(f"Error: {type(error).__name__}")

        sys.exit(2)


if __name__ == "__main__":
    main()