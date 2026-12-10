import yaml
from pathlib import Path
from framework.config_validator import validate_config
def load_yaml(file_path):
    """
    Load a YAML file and return a Python dictionary.
    """

    path = Path(file_path)

    if not path.is_file():
        raise FileNotFoundError(
            f"Configuration file not found: {file_path}"
        )

    try:
        with open(path, "r", encoding="utf-8") as file:
            config = yaml.safe_load(file)

    except yaml.YAMLError as error:
        raise ValueError(
            f"Invalid YAML file: {file_path}"
        ) from error

    if not isinstance(config, dict) or not config:
        raise ValueError(
            f"Empty or invalid configuration: {file_path}"
        )

    return config


def resolve_resources(environment_config, pipeline_config):
    """
    Resolve complete source paths and target table names.
    """

    catalog = environment_config["catalog"]
    schemas = environment_config["schemas"]
    volumes = environment_config["volumes"]

    source = pipeline_config["source"]

    source_directory = (
        f"{volumes['source_files'].rstrip('/')}/"
        f"{source['directory'].strip('/')}"
    )

    resources = {
        "source_directory": source_directory,

        "source_path": (
            f"{source_directory}/"
            f"{source['file_pattern']}"
        ),

        "bronze_table": (
            f"{catalog}.{schemas['bronze']}."
            f"{pipeline_config['bronze']['table']}"
        ),

        "silver_table": (
            f"{catalog}.{schemas['silver']}."
            f"{pipeline_config['silver']['table']}"
        ),

        "quarantine_table": (
            f"{catalog}.{schemas['quarantine']}."
            f"{pipeline_config['quarantine']['table']}"
        ),

        "archive_directory": (
            f"{volumes['archive_files'].rstrip('/')}/"
            f"{source['directory'].strip('/')}"
        ),

        "checkpoint_directory": (
            f"{volumes['checkpoints'].rstrip('/')}/"
            f"{pipeline_config['pipeline']['name']}"
        ),

        "rejected_files_directory": (
            f"{volumes['rejected_files'].rstrip('/')}/"
            f"{source['directory'].strip('/')}"
        ),

        "execution_log_table": (
            environment_config["audit"]["execution_table"]
        ),

        "step_log_table": (
            environment_config["audit"]["step_table"]
        ),

        "file_log_table": (
            environment_config["audit"]["file_table"]
        ),

        "watermark_table": (
            environment_config["audit"]["watermark_table"]
        )
    }

    return resources


def load_config(environment_path, pipeline_path):
    """
    Load and validate environment and pipeline configurations.

    Return a complete runtime configuration dictionary.
    """

    environment_config = load_yaml(environment_path)

    pipeline_config = load_yaml(pipeline_path)

    validate_config(
        environment_config,
        pipeline_config
    )

    resources = resolve_resources(
        environment_config,
        pipeline_config
    )

    runtime_config = {
        "environment": environment_config,
        "pipeline": pipeline_config,
        "resources": resources
    }

    return runtime_config