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
    Resolve complete source paths and target table names
    for file and Kafka ingestion.
    """

    catalog = environment_config["catalog"]
    schemas = environment_config["schemas"]
    volumes = environment_config["volumes"]

    source = pipeline_config["source"]
    source_type = source.get("type", "file")
    execution_mode = source.get("execution_mode", "batch")

    source_directory = (
        f"{volumes['source_files'].rstrip('/')}/"
        f"{source['directory'].strip('/')}"
    ) if source_type == "file" else None

    resources = {
        "source_directory": source_directory,

        "source_path": (
            f"{source_directory}/"
            f"{source['file_pattern']}"
        ) if source_type == "file" else (
            f"kafka://{source['connection']}/{source['topic']}"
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
        ) if source_type == "file" else None,

        "checkpoint_directory": (
            f"{volumes['checkpoints'].rstrip('/')}/"
            f"{pipeline_config['pipeline']['name']}"
        ) if source_type == "file" else None,

        "rejected_files_directory": (
            f"{volumes['rejected_files'].rstrip('/')}/"
            f"{source['directory'].strip('/')}"
        ) if source_type == "file" else None,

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

    if source_type == "kafka":

        if execution_mode == "batch":
            resources["kafka_offset_table"] = (
                environment_config["audit"]["kafka_offset_table"]
            )

        elif execution_mode == "streaming":
            resources["streaming_checkpoint_path"] = (
                f"{volumes['checkpoints'].rstrip('/')}/"
                f"{pipeline_config['pipeline']['name']}/streaming"
            )

            resources["streaming_progress_table"] = (
                environment_config["audit"].get(
                    "streaming_progress_table",
                    f"{catalog}.{schemas['audit']}.streaming_progress_log"
                )
            )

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