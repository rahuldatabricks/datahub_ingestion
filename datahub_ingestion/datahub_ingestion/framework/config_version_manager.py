'''
Generate configuration hashes.
Detect semantic configuration changes.
Publish validated runtime configurations.
Preserve previous configuration versions.
'''

import json
import yaml
import hashlib
import logging

from pathlib import Path

logger = logging.getLogger(__name__)


def generate_config_hash(
    environment_config,
    pipeline_config
):

    configuration = {
        "environment": environment_config,
        "pipeline": pipeline_config
    }

    serialized_config = json.dumps(
        configuration,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False
    )

    return hashlib.sha256(
        serialized_config.encode("utf-8")
    ).hexdigest()


def write_versioned_yaml(file_path, configuration):

    file_path = Path(file_path)

    content = yaml.safe_dump(
        configuration,
        sort_keys=False
    )

    if file_path.exists():

        with file_path.open(
            "r",
            encoding="utf-8"
        ) as existing_file:

            existing_config = yaml.safe_load(existing_file)

        if existing_config != configuration:
            raise RuntimeError(
                f"Registered configuration mismatch: {file_path}"
            )

        return str(file_path)

    with file_path.open(
        "x",
        encoding="utf-8"
    ) as output_file:

        output_file.write(content)

    logger.info(
        "Published configuration: %s",
        file_path
    )

    return str(file_path)


def publish_registered_config(
    environment_config,
    pipeline_config,
    config_hash
):

    pipeline_name = pipeline_config["pipeline"]["name"]

    registered_directory = Path(
        environment_config["deployment"][
            "registered_config_directory"
        ]
    )

    version_directory = (
        registered_directory
        / pipeline_name
        / config_hash
    )

    version_directory.mkdir(
        parents=True,
        exist_ok=True
    )

    environment_path = write_versioned_yaml(
        version_directory / "environment.yaml",
        environment_config
    )

    pipeline_path = write_versioned_yaml(
        version_directory / "pipeline.yaml",
        pipeline_config
    )

    return {
        "config_hash": config_hash,
        "version_directory": str(version_directory),
        "environment_config_path": environment_path,
        "pipeline_config_path": pipeline_path
    }