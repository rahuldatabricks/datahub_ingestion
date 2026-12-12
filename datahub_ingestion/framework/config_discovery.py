'''
Scan the configuration directory and identify pipeline YAML files.
'''
import logging

from pathlib import Path

logger = logging.getLogger(__name__)


def discover_pipeline_configs(config_directory):
    config_directory = Path(config_directory)

    if not config_directory.is_dir():
        raise NotADirectoryError(
            f"Config directory not found: {config_directory}"
        )

    config_files = []

    for file_path in sorted(config_directory.iterdir()):

        if not file_path.is_file():
            continue

        if file_path.suffix.lower() not in {".yaml", ".yml"}:
            continue

        if file_path.name == "environment.yaml":
            continue

        config_files.append(file_path)

        logger.info(
            "Pipeline configuration discovered: %s",
            file_path.name
        )

    logger.info(
        "Total pipeline configurations discovered: %s",
        len(config_files)
    )

    return config_files