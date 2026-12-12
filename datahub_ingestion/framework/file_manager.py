
"""
DataHub Ingestion Framework
Module: File Manager

Responsibilities:
    1. Validate source directories
    2. Discover source files
    3. Retrieve file metadata
    4. Create directories
    5. Archive processed files
    6. Move rejected files
"""

import logging
import shutil

from pathlib import Path
from fnmatch import fnmatchcase
from datetime import datetime, timezone


logger = logging.getLogger(__name__)


# ============================================================
# 1. Validate source directory
# ============================================================

def validate_source_directory(directory_path):
    """
    Validate whether the source directory exists.
    """

    directory = Path(directory_path)

    logger.info(
        "Validating source directory: %s",
        directory
    )

    if not directory.exists():
        raise FileNotFoundError(
            f"Source directory not found: {directory}"
        )

    if not directory.is_dir():
        raise NotADirectoryError(
            f"Invalid source directory: {directory}"
        )

    logger.info(
        "Source directory validation successful"
    )

    return True


# ============================================================
# 2. Get file metadata
# ============================================================

def get_file_metadata(file_path):
    """
    Retrieve metadata for an individual source file.
    """

    path = Path(file_path)

    if not path.is_file():
        raise FileNotFoundError(
            f"File not found: {path}"
        )

    file_stats = path.stat()

    modification_time = datetime.fromtimestamp(
        file_stats.st_mtime,
        tz=timezone.utc
    ).isoformat().replace("+00:00", "Z")

    metadata = {
        "file_name": path.name,
        "file_path": str(path),
        "file_size": file_stats.st_size,
        "file_extension": path.suffix.lower(),
        "modification_time": modification_time,
        "modification_time_ns": file_stats.st_mtime_ns
    }

    logger.info(
        "Retrieved metadata for file: %s",
        path.name
    )

    return metadata


# ============================================================
# 3. Discover source files
# ============================================================

def list_source_files(runtime_config):
    """
    Discover files based on the pipeline configuration.

    Returns:
        List of dictionaries containing file metadata.
    """

    pipeline_config = runtime_config["pipeline"]
    resources = runtime_config["resources"]

    source_directory = resources["source_directory"]

    file_pattern = pipeline_config["source"]["file_pattern"]

    logger.info(
        "Discovering source files in: %s",
        source_directory
    )

    logger.info(
        "File pattern: %s",
        file_pattern
    )

    validate_source_directory(source_directory)

    directory = Path(source_directory)

    source_files = []

    for file_path in sorted(directory.iterdir()):

        # Ignore subdirectories
        if not file_path.is_file():
            continue

        # Ignore files that do not match the pattern
        if not fnmatchcase(file_path.name, file_pattern):
            continue

        file_metadata = get_file_metadata(file_path)

        source_files.append(file_metadata)

        logger.info(
            "Discovered file: %s",
            file_path.name
        )

    logger.info(
        "Total matching source files: %s",
        len(source_files)
    )

    return source_files


# ============================================================
# 4. Create directory
# ============================================================

def create_directory(directory_path):
    """
    Create a directory if it does not already exist.
    """

    directory = Path(directory_path)

    directory.mkdir(
        parents=True,
        exist_ok=True
    )

    logger.info(
        "Directory available: %s",
        directory
    )

    return str(directory)


# ============================================================
# 5. Move file - Common internal function
# ============================================================

def _move_file(source_path, destination_directory):
    """
    Move a file to a destination directory.

    Existing destination files are never overwritten.
    """

    source = Path(source_path)

    if not source.is_file():
        raise FileNotFoundError(
            f"Source file not found: {source}"
        )

    destination_directory = Path(
        create_directory(destination_directory)
    )

    destination = destination_directory / source.name

    if source.resolve() == destination.resolve():
        raise ValueError(
            "Source and destination cannot be the same"
        )

    logger.info(
        "Moving file from %s to %s",
        source,
        destination
    )

    source_stats = source.stat()

    # Exclusive creation prevents overwriting existing files.
    with source.open("rb") as source_file:

        with destination.open("xb") as destination_file:

            shutil.copyfileobj(
                source_file,
                destination_file
            )

    # Verify the copied file size.
    if destination.stat().st_size != source_stats.st_size:
        raise IOError(
            f"Destination file size mismatch: {destination}"
        )

    # Ensure the source was not modified during copying.
    current_stats = source.stat()

    if (
        current_stats.st_size != source_stats.st_size
        or current_stats.st_mtime_ns != source_stats.st_mtime_ns
    ):
        raise IOError(
            f"Source file changed during copy: {source}"
        )

    # Delete the source only after successful verification.
    source.unlink()

    logger.info(
        "File moved successfully: %s",
        destination
    )

    return str(destination)


# ============================================================
# 6. Archive successfully processed file
# ============================================================

def archive_file(file_metadata, runtime_config):
    """
    Archive a successfully processed source file.

    This function must be called by the pipeline executor
    only after successful data processing.
    """

    pipeline_config = runtime_config["pipeline"]

    if not pipeline_config["archive"]["enabled"]:

        logger.info(
            "Archiving is disabled for this pipeline"
        )

        return {
            "status": "SKIPPED",
            "reason": "Archiving disabled",
            "source_path": file_metadata["file_path"],
            "destination_path": None
        }

    source_path = file_metadata["file_path"]

    archive_directory = (
        runtime_config["resources"]["archive_directory"]
    )

    destination_path = _move_file(
        source_path,
        archive_directory
    )

    return {
        "status": "SUCCESS",
        "source_path": source_path,
        "destination_path": destination_path
    }


# ============================================================
# 7. Move rejected file
# ============================================================

def reject_file(file_metadata, runtime_config, reason):
    """
    Move an unrecoverable source file to the rejected
    files directory.

    The pipeline executor must explicitly authorize
    this operation.
    """

    if not isinstance(reason, str) or not reason.strip():
        raise ValueError(
            "File rejection reason is required"
        )

    source_path = file_metadata["file_path"]

    rejected_directory = (
        runtime_config["resources"]["rejected_files_directory"]
    )

    logger.warning(
        "Rejecting file: %s. Reason: %s",
        source_path,
        reason
    )

    destination_path = _move_file(
        source_path,
        rejected_directory
    )

    return {
        "status": "REJECTED",
        "source_path": source_path,
        "destination_path": destination_path,
        "reason": reason
    }
