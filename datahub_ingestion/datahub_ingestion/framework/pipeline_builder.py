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

    if compute != "serverless":

        raise ValueError(
            f"Unsupported job.compute: {compute}. "
            "Only serverless compute is supported."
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
        or timeout_seconds < 1
    ):

        raise ValueError(
            f"Invalid job.timeout_seconds: "
            f"{timeout_seconds}"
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