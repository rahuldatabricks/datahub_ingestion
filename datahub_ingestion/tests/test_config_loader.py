# Databricks notebook source
import sys
import json

from pathlib import Path
from copy import deepcopy


# ============================================================
# STEP 1: Configure project root
# ============================================================

print("\nSTEP 1: Configure project root")

PROJECT_ROOT = Path(
    "/Workspace/Users/rahulsorot89@gmail.com/"
    "datahub_ingestion_framework"
)

if not PROJECT_ROOT.is_dir():
    raise RuntimeError(
        f"Project directory not found: {PROJECT_ROOT}"
    )

if not (PROJECT_ROOT / "framework").is_dir():
    raise RuntimeError("Framework directory not found")

if not (PROJECT_ROOT / "configs").is_dir():
    raise RuntimeError("Configuration directory not found")

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

print(f"Project root: {PROJECT_ROOT}")
print("Project root configured successfully")


# ============================================================
# STEP 2: Import framework modules
# ============================================================

print("\nSTEP 2: Import framework modules")

from framework.config_loader import load_yaml
from framework.config_loader import load_config
from framework.config_validator import validate_config

print("Framework modules imported successfully")


# ============================================================
# STEP 3: Define configuration paths
# ============================================================

print("\nSTEP 3: Define configuration paths")

ENVIRONMENT_PATH = (
    PROJECT_ROOT / "configs" / "environment.yaml"
)

PIPELINE_PATH = (
    PROJECT_ROOT / "configs" / "customer_ingestion.yaml"
)

print(f"Environment path: {ENVIRONMENT_PATH}")
print(f"Pipeline path: {PIPELINE_PATH}")

if not ENVIRONMENT_PATH.is_file():
    raise FileNotFoundError(ENVIRONMENT_PATH)

if not PIPELINE_PATH.is_file():
    raise FileNotFoundError(PIPELINE_PATH)

print("Both configuration files found successfully")


# ============================================================
# STEP 4: Load and validate configurations
# ============================================================

print("\nSTEP 4: Load and validate configurations")

runtime_config = load_config(
    environment_path=ENVIRONMENT_PATH,
    pipeline_path=PIPELINE_PATH
)

print("Configuration loaded successfully")
print("Configuration validation passed")


# ============================================================
# STEP 5: Display runtime configuration
# ============================================================

print("\nSTEP 5: Display runtime configuration")

print(
    json.dumps(
        runtime_config,
        indent=4
    )
)


# ============================================================
# STEP 6: Display resolved resources
# ============================================================

print("\nSTEP 6: Display resolved resources")

print("=" * 100)
print("RESOLVED PIPELINE RESOURCES")
print("=" * 100)

for key, value in runtime_config["resources"].items():

    print(f"{key:28} : {value}")

print("=" * 100)


# ============================================================
# STEP 7: Negative test - Unsupported file format
# ============================================================

print("\nSTEP 7: Test unsupported file format")

invalid_config = deepcopy(
    runtime_config["pipeline"]
)

invalid_config["source"]["format"] = "pdf"

try:

    validate_config(
        runtime_config["environment"],
        invalid_config
    )

except ValueError as error:

    assert "Unsupported format" in str(error), str(error)

    print("TEST 1: PASSED")
    print(f"Expected validation error: {error}")

else:

    raise AssertionError(
        "TEST 1: FAILED - Invalid format was not rejected"
    )


# ============================================================
# STEP 8: Negative test - Invalid primary key
# ============================================================

print("\nSTEP 8: Test invalid primary key")

invalid_config = deepcopy(
    runtime_config["pipeline"]
)

invalid_config["silver"]["primary_keys"] = [
    "employee_id"
]

try:

    validate_config(
        runtime_config["environment"],
        invalid_config
    )

except ValueError as error:

    assert (
        "Unknown column in silver.primary_keys"
        in str(error)
    ), str(error)

    print("TEST 2: PASSED")
    print(f"Expected validation error: {error}")

else:

    raise AssertionError(
        "TEST 2: FAILED - Invalid primary key was not rejected"
    )


# ============================================================
# STEP 9: Negative test - Invalid DQ threshold
# ============================================================

print("\nSTEP 9: Test invalid DQ threshold")

invalid_config = deepcopy(
    runtime_config["pipeline"]
)

invalid_config["data_quality"]["checks"][0]["threshold"] = -10

try:

    validate_config(
        runtime_config["environment"],
        invalid_config
    )

except ValueError as error:

    assert (
        "DQ threshold must be a non-negative integer"
        in str(error)
    ), str(error)

    print("TEST 3: PASSED")
    print(f"Expected validation error: {error}")

else:

    raise AssertionError(
        "TEST 3: FAILED - Invalid threshold was not rejected"
    )


# ============================================================
# STEP 10: Read source data using runtime configuration
# ============================================================

print("\nSTEP 10: Read source data")

source_config = runtime_config["pipeline"]["source"]

source_path = runtime_config["resources"]["source_path"]

print(f"Source format: {source_config['format']}")
print(f"Source path: {source_path}")
print(f"Reader options: {source_config['options']}")

df = (
    spark.read
    .format(source_config["format"])
    .options(**source_config["options"])
    .load(source_path)
)

display(df)


# ============================================================
# STEP 11: Verify source schema and record count
# ============================================================

print("\nSTEP 11: Verify source schema and record count")

df.printSchema()

source_count = df.count()

print(f"Source record count: {source_count}")

assert source_count == 7, (
    f"Expected 7 records, found {source_count}"
)

expected_columns = [
    column["name"]
    for column in runtime_config["pipeline"]["schema"]["columns"]
]

assert df.columns == expected_columns, (
    f"Expected columns: {expected_columns}, "
    f"Actual columns: {df.columns}"
)

print("TEST 4: PASSED - Source record count")
print("TEST 5: PASSED - Source column validation")


# ============================================================
# STEP 12: Final execution summary
# ============================================================

print("\n" + "=" * 70)
print("DATAHUB FRAMEWORK - CONFIGURATION TEST SUMMARY")
print("=" * 70)

print(
    f"Pipeline        : "
    f"{runtime_config['pipeline']['pipeline']['name']}"
)

print(
    f"Environment     : "
    f"{runtime_config['environment']['environment']}"
)

print(f"Source records  : {source_count}")
print("Configuration   : VALID")
print("Resource paths  : RESOLVED")
print("Negative tests  : PASSED")
print("Source reading  : PASSED")
print("Overall status  : SUCCESS")

print("=" * 70)