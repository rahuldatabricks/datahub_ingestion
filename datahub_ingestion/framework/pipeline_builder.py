"""
DataHub Ingestion Framework
Module: Pipeline Builder

Current implementation:
    1. Validate job configuration
    2. Validate schedule configuration
    3. Determine pipeline enablement
    4. Generate job name
    5. Resolve execution notebook path
    6. Build Lakeflow job definition
    7. Configure serverless job dependencies
    8. Configure job schedule
"""

import logging

from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from bootstrap import get_notebook_path


logger = logging.getLogger(__name__)


# ======================================================
# VALIDATE JOB CONFIGURATION
# ======================================================

def validate_job_config(pipeline_config):

    job_config = pipeline_config.get("job", {})

    if not isinstance(job_config, dict):

        raise ValueError(
            "job configuration must be a dictionary"
        )

    enabled = job_config.get("enabled", True)

    if not isinstance(enabled, bool):

        raise ValueError(
            "job.enabled must be a boolean"
        )

    compute = job_config.get(
        "compute",
        "serverless"
    )

    continuous = is_processing_time_pipeline(pipeline_config)
    expected_compute = "classic" if continuous else "serverless"

    if compute != expected_compute:

        raise ValueError(
            f"Unsupported job.compute: {compute}. "
            f"Expected {expected_compute} compute."
        )

    max_concurrent_runs = job_config.get(
        "max_concurrent_runs",
        1
    )

    if (
        type(max_concurrent_runs) is not int
        or max_concurrent_runs != 1
    ):

        raise ValueError(
            "job.max_concurrent_runs must be 1"
        )

    max_retries = job_config.get(
        "max_retries",
        0
    )

    if (
        type(max_retries) is not int
        or max_retries < 0
    ):

        raise ValueError(
            f"Invalid job.max_retries: {max_retries}"
        )

    timeout_seconds = job_config.get(
        "timeout_seconds",
        3600
    )

    if (
        type(timeout_seconds) is not int
        or (timeout_seconds != 0 if continuous else timeout_seconds < 1)
    ):

        raise ValueError(
            f"Invalid job.timeout_seconds: "
            f"{timeout_seconds}"
        )

    # --------------------------------------------------
    # VALIDATE JOB DEPENDENCIES
    # --------------------------------------------------

    dependencies = job_config.get(
        "dependencies",
        []
    )

    if (
        not isinstance(dependencies, list)
        or any(
            not isinstance(dependency, str)
            or not dependency.strip()
            for dependency in dependencies
        )
    ):

        raise ValueError(
            "job.dependencies must be a list "
            "of non-empty strings"
        )

    if len(dependencies) != len(set(dependencies)):

        raise ValueError(
            "Duplicate job dependencies"
        )

    environment_version = job_config.get(
        "environment_version",
        "4"
    )

    if (
        not isinstance(environment_version, str)
        or not environment_version.isdigit()
        or int(environment_version) < 1
    ):

        raise ValueError(
            "job.environment_version must be "
            "a positive numeric string"
        )

    # --------------------------------------------------
    # VALIDATE SCHEDULE CONFIGURATION
    # --------------------------------------------------

    schedule_config = pipeline_config.get(
        "schedule",
        {}
    )

    if not isinstance(schedule_config, dict):

        raise ValueError(
            "schedule configuration must be a dictionary"
        )

    schedule_enabled = schedule_config.get(
        "enabled",
        False
    )

    if not isinstance(schedule_enabled, bool):

        raise ValueError(
            "schedule.enabled must be a boolean"
        )

    if continuous and schedule_enabled:
        raise ValueError("Streaming jobs cannot use a cron schedule")

    if schedule_enabled:

        cron = schedule_config.get("cron")

        timezone = schedule_config.get("timezone")

        if (
            not isinstance(cron, str)
            or len(cron.split()) not in [6, 7]
        ):

            raise ValueError(
                f"Invalid Quartz cron expression: {cron}"
            )

        if (
            not isinstance(timezone, str)
            or not timezone.strip()
        ):

            raise ValueError(
                "Schedule timezone is required"
            )

        try:

            ZoneInfo(timezone)

        except ZoneInfoNotFoundError as error:

            raise ValueError(
                f"Invalid schedule timezone: {timezone}"
            ) from error

    return True


# ======================================================
# CHECK WHETHER PIPELINE IS ENABLED
# ======================================================

def is_pipeline_enabled(pipeline_config):

    pipeline_enabled = pipeline_config[
        "pipeline"
    ].get(
        "enabled",
        True
    )

    job_enabled = pipeline_config.get(
        "job",
        {}
    ).get(
        "enabled",
        True
    )

    return pipeline_enabled and job_enabled


# ======================================================
# GENERATE JOB NAME
# ======================================================

def get_job_name(
    environment_config,
    pipeline_config
):

    deployment = environment_config["deployment"]

    job_name_prefix = deployment["job_name_prefix"]

    pipeline_name = pipeline_config[
        "pipeline"
    ][
        "name"
    ]

    return f"{job_name_prefix}_{pipeline_name}"


# ======================================================
# BUILD LAKEFLOW JOB DEFINITION
# ======================================================

def build_job_definition(
    environment_config,
    pipeline_config,
    registered_config
):

    validate_job_config(
        pipeline_config
    )

    deployment = environment_config["deployment"]

    job_config = pipeline_config.get(
        "job",
        {}
    )

    schedule_config = pipeline_config.get(
        "schedule",
        {}
    )

    pipeline_name = pipeline_config[
        "pipeline"
    ][
        "name"
    ]

    pipeline_enabled = is_pipeline_enabled(
        pipeline_config
    )

    job_name = get_job_name(
        environment_config,
        pipeline_config
    )

    # --------------------------------------------------
    # RESOLVE NOTEBOOK PATH FROM BOOTSTRAP
    # --------------------------------------------------

    notebook_path = get_notebook_path(
        deployment["execution_notebook"]
    )

    # --------------------------------------------------
    # BUILD NOTEBOOK PARAMETERS
    # --------------------------------------------------

    notebook_parameters = {

        "environment_config": registered_config[
            "environment_config_path"
        ],

        "pipeline_config": registered_config[
            "pipeline_config_path"
        ]
    }

    # --------------------------------------------------
    # BUILD JOB DEFINITION
    # --------------------------------------------------

    job_definition = {

        "name": job_name,

        "max_concurrent_runs": job_config.get(
            "max_concurrent_runs",
            1
        ),

        "tags": {

            "managed_by": "datahub_controller",

            "pipeline_name": pipeline_name,

            "environment": environment_config[
                "environment"
            ],

            "config_hash": registered_config[
                "config_hash"
            ]
        },

        "tasks": [

            {

                "task_key": "execute_pipeline",

                "notebook_task": {

                    "notebook_path": notebook_path,

                    "source": "WORKSPACE",

                    "base_parameters": (
                        notebook_parameters
                    )
                },

                "max_retries": job_config.get(
                    "max_retries",
                    0
                ),

                "timeout_seconds": job_config.get(
                    "timeout_seconds",
                    3600
                )
            }
        ]
    }

    # --------------------------------------------------
    # BUILD SERVERLESS JOB ENVIRONMENT
    # --------------------------------------------------

    dependencies = job_config.get(
        "dependencies",
        []
    )

    if is_processing_time_pipeline(pipeline_config):
        configure_streaming_job(job_definition, environment_config, job_config, pipeline_enabled)

    elif dependencies or "environment_version" in job_config:

        environment_key = "default"

        job_definition["environments"] = [

            {

                "environment_key": environment_key,

                "spec": {

                    "environment_version": job_config.get(
                        "environment_version",
                        "4"
                    ),

                    "dependencies": dependencies
                }
            }
        ]

        job_definition["tasks"][0][
            "environment_key"
        ] = environment_key

        logger.info(
            "Serverless job environment configured | "
            "Pipeline: %s | Dependencies: %s",
            pipeline_name,
            len(dependencies)
        )

    # --------------------------------------------------
    # BUILD JOB SCHEDULE
    # --------------------------------------------------

    if schedule_config.get(
        "enabled",
        False
    ):

        job_definition["schedule"] = {

            "quartz_cron_expression": (
                schedule_config["cron"]
            ),

            "timezone_id": (
                schedule_config["timezone"]
            ),

            "pause_status": (

                "UNPAUSED"

                if pipeline_enabled

                else "PAUSED"
            )
        }

    logger.info(
        "Job definition generated | "
        "Pipeline: %s | Job: %s | Notebook: %s",
        pipeline_name,
        job_name,
        notebook_path
    )

    return job_definition

# ======================================================
# CONFIGURE CONTINUOUS KAFKA STREAMING JOB
# ======================================================

def is_streaming_pipeline(pipeline_config):
    source = pipeline_config.get("source", {})
    return source.get("type") == "kafka" and source.get("execution_mode") == "streaming"


def is_processing_time_pipeline(pipeline_config):
    return is_streaming_pipeline(pipeline_config) and pipeline_config.get("streaming", {}).get("trigger", {}).get("type") == "processing_time"


def configure_streaming_job(job_definition, environment_config, job_config, pipeline_enabled):
    # Use a dedicated classic job cluster supplied by the environment.
    from copy import deepcopy

    cluster = environment_config["deployment"].get("streaming_new_cluster")
    if not isinstance(cluster, dict) or not cluster:
        raise ValueError("deployment.streaming_new_cluster must contain a valid classic job cluster configuration")

    task = job_definition["tasks"][0]
    task["new_cluster"] = deepcopy(cluster)
    # Continuous jobs manage retries at the job level.
    task.pop("max_retries", None)
    dependencies = job_config.get("dependencies", [])
    if dependencies:
        task["libraries"] = [{"pypi": {"package": package}} for package in dependencies]

    job_definition["continuous"] = {
        "pause_status": "UNPAUSED" if pipeline_enabled else "PAUSED"
    }
