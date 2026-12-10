# Databricks notebook source
import sys
import copy
import json
import logging
import importlib

from pathlib import Path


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
        f"Unable to discover project root from: "
        f"{current_directory}"
    )

sys.path.insert(
    0,
    str(project_root)
)

importlib.invalidate_caches()


# ======================================================
# STEP 2: IMPORT BOOTSTRAP
# ======================================================

from bootstrap import (
    PROJECT_ROOT,
    CONFIG_DIRECTORY,
    ENVIRONMENT_CONFIG_PATH,
    initialize_project,
    get_notebook_path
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
        "%(message)s"
    ),
    stream=sys.stdout,
    force=True
)


# ======================================================
# STEP 4: IMPORT FRAMEWORK MODULES
# ======================================================

from framework.config_loader import (
    load_config
)

from framework.config_discovery import (
    discover_pipeline_configs
)

from framework.config_version_manager import (
    generate_config_hash
)

from framework.pipeline_builder import (
    build_job_definition,
    validate_job_config
)


# ======================================================
# STEP 5: LOAD BASE CONFIGURATION
# ======================================================

runtime_config = load_config(

    environment_path=ENVIRONMENT_CONFIG_PATH,

    pipeline_path=(
        CONFIG_DIRECTORY / "customer_ingestion.yaml"
    )
)

environment_config = runtime_config[
    "environment"
]

pipeline_config = runtime_config[
    "pipeline"
]

config_hash = generate_config_hash(
    environment_config,
    pipeline_config
)


# ======================================================
# STEP 6: PREPARE REGISTERED CONFIGURATION PATHS
# ======================================================

version_directory = (

    Path(
        environment_config["deployment"][
            "registered_config_directory"
        ]
    )

    / pipeline_config["pipeline"]["name"]

    / config_hash
)

registered_config = {

    "config_hash": config_hash,

    "version_directory": str(
        version_directory
    ),

    "environment_config_path": str(
        version_directory / "environment.yaml"
    ),

    "pipeline_config_path": str(
        version_directory / "pipeline.yaml"
    )
}


# ======================================================
# STEP 7: INITIALIZE TEST VARIABLES
# ======================================================

test_results = []


def execute_test(
    test_name,
    test_function
):

    try:

        test_function()

        test_results.append({

            "test_name": test_name,

            "status": "PASS",

            "error": None
        })

        print(
            f"PASS | {test_name}"
        )

    except Exception as error:

        test_results.append({

            "test_name": test_name,

            "status": "FAIL",

            "error": str(error)
        })

        print(
            f"FAIL | {test_name}"
        )

        print(
            f"     | Error: {error}"
        )


# ======================================================
# TC01: DISCOVER CONFIGURATIONS
# ======================================================

def test_config_discovery():

    config_files = discover_pipeline_configs(
        CONFIG_DIRECTORY
    )

    config_names = [

        config_file.name

        for config_file in config_files
    ]

    assert len(config_files) >= 1, (
        "No pipeline configurations discovered"
    )

    assert "environment.yaml" not in config_names, (
        "Environment YAML incorrectly discovered"
    )

    assert "customer_ingestion.yaml" in config_names, (
        "Customer configuration not discovered"
    )


# ======================================================
# TC02: LOAD CONFIGURATION
# ======================================================

def test_config_loading():

    assert pipeline_config["pipeline"]["name"] == (
        "customer_ingestion"
    )

    assert environment_config["catalog"] == (
        "datahub"
    )

    assert runtime_config["resources"][
        "bronze_table"
    ] == "datahub.bronze.customer_raw"


# ======================================================
# TC03: VALIDATE JOB CONFIGURATION
# ======================================================

def test_job_validation():

    assert validate_job_config(
        pipeline_config
    ) is True


# ======================================================
# TC04: GENERATE CONFIGURATION HASH
# ======================================================

def test_config_hash():

    assert isinstance(
        config_hash,
        str
    )

    assert len(config_hash) == 64

    assert all(

        character in "0123456789abcdef"

        for character in config_hash
    )


# ======================================================
# TC05: DETECT UNCHANGED CONFIGURATION
# ======================================================

def test_unchanged_configuration():

    unchanged_hash = generate_config_hash(

        copy.deepcopy(
            environment_config
        ),

        copy.deepcopy(
            pipeline_config
        )
    )

    assert unchanged_hash == config_hash


# ======================================================
# TC06: DETECT MODIFIED CONFIGURATION
# ======================================================

def test_modified_configuration():

    modified_config = copy.deepcopy(
        pipeline_config
    )

    job_config = modified_config.setdefault(
        "job",
        {}
    )

    job_config["timeout_seconds"] = (

        job_config.get(
            "timeout_seconds",
            3600
        )

        + 1800
    )

    modified_hash = generate_config_hash(
        environment_config,
        modified_config
    )

    assert modified_hash != config_hash


# ======================================================
# TC07: GENERATE JOB DEFINITION
# ======================================================

def test_job_definition():

    job_definition = build_job_definition(
        environment_config,
        pipeline_config,
        registered_config
    )

    assert job_definition["name"] == (
        "datahub_customer_ingestion"
    )

    assert len(
        job_definition["tasks"]
    ) == 1

    task = job_definition["tasks"][0]

    assert task["task_key"] == (
        "execute_pipeline"
    )

    expected_notebook_path = get_notebook_path(
        environment_config["deployment"][
            "execution_notebook"
        ]
    )

    assert task["notebook_task"][
        "notebook_path"
    ] == expected_notebook_path

    assert expected_notebook_path.endswith(
        "/notebooks/run_bronze_pipeline"
    )

    assert task["notebook_task"][
        "source"
    ] == "WORKSPACE"


# ======================================================
# TC08: VALIDATE NOTEBOOK PARAMETERS
# ======================================================

def test_notebook_parameters():

    job_definition = build_job_definition(
        environment_config,
        pipeline_config,
        registered_config
    )

    parameters = job_definition["tasks"][0][
        "notebook_task"
    ][
        "base_parameters"
    ]

    assert parameters[
        "environment_config"
    ] == registered_config[
        "environment_config_path"
    ]

    assert parameters[
        "pipeline_config"
    ] == registered_config[
        "pipeline_config_path"
    ]

    assert parameters[
        "environment_config"
    ].startswith(
        "/Volumes/"
    )

    assert parameters[
        "pipeline_config"
    ].startswith(
        "/Volumes/"
    )


# ======================================================
# TC09: GENERATE JOB SCHEDULE
# ======================================================

def test_job_schedule():

    scheduled_config = copy.deepcopy(
        pipeline_config
    )

    scheduled_config[
        "pipeline"
    ][
        "enabled"
    ] = True

    scheduled_config.setdefault(
        "job",
        {}
    )["enabled"] = True

    scheduled_config["schedule"] = {

        "enabled": True,

        "cron": "0 0 * * * ?",

        "timezone": "America/Edmonton"
    }

    scheduled_job = build_job_definition(
        environment_config,
        scheduled_config,
        registered_config
    )

    assert scheduled_job["schedule"][
        "quartz_cron_expression"
    ] == "0 0 * * * ?"

    assert scheduled_job["schedule"][
        "timezone_id"
    ] == "America/Edmonton"

    assert scheduled_job["schedule"][
        "pause_status"
    ] == "UNPAUSED"


# ======================================================
# TC10: PAUSE DISABLED PIPELINE SCHEDULE
# ======================================================

def test_disabled_pipeline():

    disabled_config = copy.deepcopy(
        pipeline_config
    )

    disabled_config[
        "pipeline"
    ][
        "enabled"
    ] = False

    disabled_config["schedule"] = {

        "enabled": True,

        "cron": "0 0 * * * ?",

        "timezone": "America/Edmonton"
    }

    disabled_job = build_job_definition(
        environment_config,
        disabled_config,
        registered_config
    )

    assert disabled_job["schedule"][
        "pause_status"
    ] == "PAUSED"


# ======================================================
# TC11: REJECT INVALID JOB CONFIGURATION
# ======================================================

def test_invalid_job_configuration():

    invalid_config = copy.deepcopy(
        pipeline_config
    )

    invalid_config.setdefault(
        "job",
        {}
    )["max_retries"] = -1

    try:

        validate_job_config(
            invalid_config
        )

    except ValueError:

        return

    raise AssertionError(
        "Invalid retry configuration was accepted"
    )


# ======================================================
# STEP 8: EXECUTE ALL TESTS
# ======================================================

print("=" * 80)

print("DATAHUB PIPELINE REGISTRATION TEST")

print("=" * 80)

print("Project Root:", PROJECT_ROOT)

print("Config Directory:", CONFIG_DIRECTORY)

print("Configuration Hash:", config_hash)

print("-" * 80)


test_cases = [

    (
        "TC01 - Discover pipeline configurations",
        test_config_discovery
    ),

    (
        "TC02 - Load and validate configuration",
        test_config_loading
    ),

    (
        "TC03 - Validate Job configuration",
        test_job_validation
    ),

    (
        "TC04 - Generate configuration hash",
        test_config_hash
    ),

    (
        "TC05 - Detect unchanged configuration",
        test_unchanged_configuration
    ),

    (
        "TC06 - Detect modified configuration",
        test_modified_configuration
    ),

    (
        "TC07 - Generate Lakeflow Job definition",
        test_job_definition
    ),

    (
        "TC08 - Validate notebook parameters",
        test_notebook_parameters
    ),

    (
        "TC09 - Generate Job schedule",
        test_job_schedule
    ),

    (
        "TC10 - Pause disabled pipeline schedule",
        test_disabled_pipeline
    ),

    (
        "TC11 - Reject invalid Job configuration",
        test_invalid_job_configuration
    )
]


for test_name, test_function in test_cases:

    execute_test(
        test_name,
        test_function
    )


# ======================================================
# STEP 9: GENERATE TEST SUMMARY
# ======================================================

passed_tests = sum(

    result["status"] == "PASS"

    for result in test_results
)

failed_tests = sum(

    result["status"] == "FAIL"

    for result in test_results
)

print()

print("=" * 80)

print("TEST EXECUTION SUMMARY")

print("=" * 80)

print("Total Tests    :", len(test_results))

print("Passed Tests   :", passed_tests)

print("Failed Tests   :", failed_tests)

print(
    "Overall Status :",
    "SUCCESS" if failed_tests == 0 else "FAILED"
)

print("=" * 80)


# ======================================================
# STEP 10: HANDLE FAILED TESTS
# ======================================================

if failed_tests > 0:

    print("\nFAILED TEST DETAILS")

    for result in test_results:

        if result["status"] == "FAIL":

            print(
                "Test:",
                result["test_name"]
            )

            print(
                "Error:",
                result["error"]
            )

            print("-" * 80)

    raise RuntimeError(
        f"{failed_tests} registration tests failed"
    )


# ======================================================
# STEP 11: DISPLAY GENERATED JOB DEFINITION
# ======================================================

job_definition = build_job_definition(
    environment_config,
    pipeline_config,
    registered_config
)

print()

print("=" * 80)

print("GENERATED LAKEFLOW JOB DEFINITION")

print("=" * 80)

print(
    json.dumps(
        job_definition,
        indent=4
    )
)

print("=" * 80)

print("ALL REGISTRATION TESTS PASSED")