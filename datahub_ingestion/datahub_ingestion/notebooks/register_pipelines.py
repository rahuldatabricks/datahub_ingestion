# Databricks notebook source
import sys
import json
import logging
import importlib

from pathlib import Path
from datetime import datetime, timezone


# ======================================================
# STEP 1: DISCOVER PROJECT ROOT
# ======================================================

current_directory = Path.cwd().resolve()

project_root = next(
    (
        directory
        for directory in [
            current_directory,
            *current_directory.parents
        ]
        if (directory / "bootstrap.py").is_file()
        and (directory / "framework").is_dir()
        and (directory / "configs").is_dir()
    ),
    None
)

if project_root is None:

    raise RuntimeError(
        f"Unable to discover project root. "
        f"Current directory: {current_directory}"
    )

if str(project_root) not in sys.path:

    sys.path.insert(
        0,
        str(project_root)
    )

importlib.invalidate_caches()


# ======================================================
# STEP 2: IMPORT CENTRALIZED PROJECT CONFIGURATION
# ======================================================

from bootstrap import (
    PROJECT_ROOT,
    CONFIG_DIRECTORY,
    ENVIRONMENT_CONFIG_PATH,
    initialize_project,
    print_project_info
)

initialize_project()


# ======================================================
# STEP 3: INITIALIZE LOGGING
# ======================================================

logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s | "
        "%(levelname)s | "
        "%(name)s | "
        "%(message)s"
    ),
    stream=sys.stdout,
    force=True
)

logger = logging.getLogger(
    "pipeline_registration"
)


# ======================================================
# STEP 4: IMPORT FRAMEWORK MODULES
# ======================================================

from framework.registration_controller import (
    register_pipelines
)


# ======================================================
# STEP 5: INITIALIZE NOTEBOOK PARAMETERS
# ======================================================

dbutils.widgets.dropdown(
    "registration_mode",
    "PLAN",
    ["PLAN", "APPLY"],
    "Registration Mode"
)

dbutils.widgets.text(
    "pipeline_name",
    "ALL",
    "Pipeline Name"
)


# ------------------------------------------------------
# READ REGISTRATION MODE
# ------------------------------------------------------

registration_mode = (
    dbutils.widgets
    .get("registration_mode")
    .strip()
    .upper()
)

if registration_mode not in [
    "PLAN",
    "APPLY"
]:

    raise ValueError(
        f"Invalid registration mode: "
        f"{registration_mode}"
    )


# ------------------------------------------------------
# READ PIPELINE NAME
# ------------------------------------------------------

pipeline_name = (
    dbutils.widgets
    .get("pipeline_name")
    .strip()
)

if not pipeline_name:

    raise ValueError(
        "Pipeline name cannot be empty"
    )

if pipeline_name.upper() == "ALL":

    pipeline_name = "ALL"


# ------------------------------------------------------
# DETERMINE REGISTRATION SCOPE
# ------------------------------------------------------

registration_scope = (

    "ALL"

    if pipeline_name == "ALL"

    else "SINGLE"
)


# ======================================================
# STEP 6: INITIALIZE EXECUTION
# ======================================================

start_time = datetime.now(timezone.utc)

registration_result = None

print("=" * 100)

print("DATAHUB PIPELINE REGISTRATION CONTROLLER")

print("=" * 100)

print(
    "Registration Mode  :",
    registration_mode
)

print(
    "Registration Scope :",
    registration_scope
)

print(
    "Requested Pipeline :",
    pipeline_name
)

print(
    "Start Time         :",
    start_time.isoformat()
)

print(
    "Project Root       :",
    PROJECT_ROOT
)

print(
    "Config Directory   :",
    CONFIG_DIRECTORY
)

print(
    "Environment YAML   :",
    ENVIRONMENT_CONFIG_PATH
)

print("=" * 100)

print_project_info()


# ======================================================
# STEP 7: VALIDATE CONFIGURATION DIRECTORY
# ======================================================

if not CONFIG_DIRECTORY.is_dir():

    raise NotADirectoryError(
        f"Configuration directory not found: "
        f"{CONFIG_DIRECTORY}"
    )

if not ENVIRONMENT_CONFIG_PATH.is_file():

    raise FileNotFoundError(
        f"Environment configuration not found: "
        f"{ENVIRONMENT_CONFIG_PATH}"
    )

logger.info(
    "Configuration directory validation successful"
)


# ======================================================
# STEP 8: EXECUTE REGISTRATION CONTROLLER
# ======================================================

try:

    logger.info(
        "Starting pipeline registration"
    )

    logger.info(
        "Registration mode: %s",
        registration_mode
    )

    logger.info(
        "Registration scope: %s",
        registration_scope
    )

    logger.info(
        "Requested pipeline: %s",
        pipeline_name
    )

    registration_result = register_pipelines(

        spark=spark,

        config_directory=CONFIG_DIRECTORY,

        registration_mode=registration_mode,

        pipeline_name=pipeline_name
    )

    logger.info(
        "Registration controller execution completed"
    )

except Exception:

    logger.exception(
        "Pipeline registration controller failed"
    )

    raise


# ======================================================
# STEP 9: CALCULATE EXECUTION DURATION
# ======================================================

end_time = datetime.now(timezone.utc)

duration_seconds = (
    end_time - start_time
).total_seconds()


# ======================================================
# STEP 10: PRINT PIPELINE REGISTRATION RESULTS
# ======================================================

print()

print("=" * 100)

print("PIPELINE REGISTRATION RESULTS")

print("=" * 100)

print(
    f"{'PIPELINE NAME':<30}"
    f"{'ACTION':<20}"
    f"{'STATUS':<15}"
    f"{'JOB ID':<20}"
)

print("-" * 100)

for result in registration_result.get(
    "results",
    []
):

    result_pipeline_name = (

        result.get("pipeline_name")

        or result.get("config_file")

        or "UNKNOWN"
    )

    action = result.get(
        "action",
        "UNKNOWN"
    )

    status = result.get(
        "status",
        "UNKNOWN"
    )

    job_id = result.get(
        "job_id"
    )

    job_id_display = (

        str(job_id)

        if job_id is not None

        else "-"
    )

    print(
        f"{str(result_pipeline_name):<30}"
        f"{str(action):<20}"
        f"{str(status):<15}"
        f"{job_id_display:<20}"
    )

    if result.get("error_message"):

        print(
            f"    Error: "
            f"{result['error_message']}"
        )

print("-" * 100)


# ======================================================
# STEP 11: PRINT REGISTRATION SUMMARY
# ======================================================

print()

print("=" * 100)

print("REGISTRATION EXECUTION SUMMARY")

print("=" * 100)

print(
    "Registration Run ID       :",
    registration_result.get(
        "registration_run_id"
    )
)

print(
    "Registration Mode         :",
    registration_mode
)

print(
    "Registration Scope        :",
    registration_scope
)

print(
    "Requested Pipeline        :",
    pipeline_name
)

print(
    "Configurations Discovered  :",
    registration_result.get(
        "configurations_discovered",
        0
    )
)

print(
    "Configurations Selected    :",
    registration_result.get(
        "configurations_selected",
        0
    )
)

print(
    "Configurations Validated   :",
    registration_result.get(
        "configurations_validated",
        0
    )
)

print(
    "Configurations Ignored     :",
    registration_result.get(
        "configurations_ignored",
        0
    )
)

print(
    "Discovery Error Count      :",
    registration_result.get(
        "discovery_error_count",
        0
    )
)

print(
    "Create Count               :",
    registration_result.get(
        "create_count",
        0
    )
)

print(
    "Update Count               :",
    registration_result.get(
        "update_count",
        0
    )
)

print(
    "Skip Count                 :",
    registration_result.get(
        "skip_count",
        0
    )
)

print(
    "Disabled Count             :",
    registration_result.get(
        "disabled_count",
        0
    )
)

print(
    "Missing Config Count       :",
    registration_result.get(
        "missing_count",
        0
    )
)

print(
    "Failed Count               :",
    registration_result.get(
        "failed_count",
        0
    )
)

print(
    "Start Time                 :",
    start_time.isoformat()
)

print(
    "End Time                   :",
    end_time.isoformat()
)

print(
    "Duration Seconds           :",
    round(duration_seconds, 2)
)

print(
    "Overall Status             :",
    registration_result.get(
        "status",
        "UNKNOWN"
    )
)

print("=" * 100)


# ======================================================
# STEP 12: PRINT DETAILED JSON RESULT
# ======================================================

print()

print("=" * 100)

print("DETAILED REGISTRATION RESULT")

print("=" * 100)

print(
    json.dumps(
        registration_result,
        indent=4,
        default=str
    )
)

print("=" * 100)


# ======================================================
# STEP 13: VALIDATE FINAL EXECUTION STATUS
# ======================================================

failed_count = registration_result.get(
    "failed_count",
    0
)

overall_status = registration_result.get(
    "status"
)

if (
    failed_count > 0
    or overall_status in [
        "FAILED",
        "PARTIAL_SUCCESS"
    ]
):

    logger.error(
        "Registration completed with %s failures",
        failed_count
    )

    raise RuntimeError(
        f"Pipeline registration failed. "
        f"Requested pipeline: {pipeline_name}. "
        f"Failed configurations: {failed_count}"
    )

if overall_status != "SUCCESS":

    raise RuntimeError(
        f"Unexpected registration status: "
        f"{overall_status}"
    )

logger.info(
    "Pipeline registration completed successfully"
)


# ======================================================
# STEP 14: RETURN NOTEBOOK EXECUTION RESULT
# ======================================================

dbutils.notebook.exit(
    json.dumps(
        registration_result,
        default=str
    )
)