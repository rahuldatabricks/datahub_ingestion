"""
DataHub Ingestion Framework
Module: Bronze Loader

+--------------------------------+------------------------------------+
| Function                       | Responsibility                     |
+--------------------------------+------------------------------------+
| get_bronze_config()            | Retrieve Bronze configuration      |
| get_bronze_table()             | Resolve target table name          |
| validate_write_mode()          | Validate append or overwrite mode  |
| table_exists()                 | Check target table existence       |
| validate_bronze_table_schema() | Validate existing table schema     |
| validate_delta_table()         | Validate Delta table format        |
| load_bronze()                  | Execute distributed Delta write    |
+--------------------------------+------------------------------------+
"""

import logging
import time

from datetime import datetime, timezone


logger = logging.getLogger(__name__)


# ======================================================
# SUPPORTED BRONZE WRITE MODES
# ======================================================

SUPPORTED_WRITE_MODES = {
    "append",
    "overwrite"
}


# ======================================================
# SUPPORTED SCHEMA ACTIONS
# ======================================================

SUPPORTED_SCHEMA_ACTIONS = {
    "CREATE_AUTO",
    "CREATE_MAPPED",
    "LOAD_EXISTING",
    "SKIP"
}


# ======================================================
# FRAMEWORK METADATA COLUMNS
# ======================================================

METADATA_COLUMNS = {
    "_run_id",
    "_pipeline_name",
    "_source_file",
    "_ingestion_ts"
}


# ======================================================
# GET CURRENT UTC TIME
# ======================================================

def utc_now():

    return datetime.now(timezone.utc)


# ======================================================
# GET BRONZE CONFIGURATION
# ======================================================

def get_bronze_config(runtime_config):

    return runtime_config["pipeline"]["bronze"]


# ======================================================
# GET PIPELINE NAME
# ======================================================

def get_pipeline_name(runtime_config):

    return runtime_config["pipeline"]["pipeline"]["name"]


# ======================================================
# GET BRONZE TABLE NAME
# ======================================================

def get_bronze_table(runtime_config):

    return runtime_config["resources"]["bronze_table"]


# ======================================================
# CHECK WHETHER BRONZE IS ENABLED
# ======================================================

def is_bronze_enabled(runtime_config):

    bronze_config = get_bronze_config(runtime_config)

    return bronze_config.get("enabled", True)


# ======================================================
# VALIDATE WRITE MODE
# ======================================================

def validate_write_mode(write_mode):

    if write_mode not in SUPPORTED_WRITE_MODES:

        raise ValueError(
            f"Unsupported Bronze write mode: {write_mode}. "
            f"Supported modes: {sorted(SUPPORTED_WRITE_MODES)}"
        )

    return write_mode


# ======================================================
# VALIDATE SCHEMA ACTION
# ======================================================

def validate_schema_action(action):

    if action not in SUPPORTED_SCHEMA_ACTIONS:

        raise ValueError(
            f"Unsupported schema action: {action}"
        )

    return action


# ======================================================
# QUOTE TABLE IDENTIFIER
# ======================================================

def quote_table_name(table_name):

    table_parts = table_name.split(".")

    if len(table_parts) != 3:

        raise ValueError(
            "Expected fully qualified table name: "
            "catalog.schema.table"
        )

    return ".".join(
        "`" + part.replace("`", "``") + "`"
        for part in table_parts
    )


# ======================================================
# CHECK TARGET TABLE EXISTENCE
# ======================================================

def table_exists(spark, table_name):

    exists = spark.catalog.tableExists(table_name)

    logger.info(
        "Target table: %s | Exists: %s",
        table_name,
        exists
    )

    return exists


# ======================================================
# GET BUSINESS COLUMN COUNT
# ======================================================

def get_business_column_count(df):

    return len([
        column
        for column in df.columns
        if column.lower() not in METADATA_COLUMNS
    ])


# ======================================================
# GET DATAFRAME SCHEMA
# ======================================================

def get_dataframe_schema(df):

    return {
        field.name: field.dataType
        for field in df.schema.fields
    }


# ======================================================
# VALIDATE EXISTING DELTA TABLE
# ======================================================

def validate_delta_table(spark, table_name):

    logger.info(
        "Validating existing Delta table: %s",
        table_name
    )

    quoted_table = quote_table_name(table_name)

    table_detail = spark.sql(
        f"DESCRIBE DETAIL {quoted_table}"
    ).first()

    if table_detail is None:

        raise ValueError(
            f"Unable to retrieve table details: {table_name}"
        )

    table_format = table_detail["format"]

    if not table_format or table_format.lower() != "delta":

        raise ValueError(
            "INVALID_TARGET_TABLE_FORMAT: "
            f"Target table: {table_name}. "
            "Expected format: delta. "
            f"Actual format: {table_format}."
        )

    logger.info(
        "Target table format validation successful"
    )

    return True


# ======================================================
# VALIDATE FINAL BRONZE DATAFRAME SCHEMA
# ======================================================

def validate_bronze_table_schema(
    spark,
    df,
    table_name
):

    logger.info(
        "Validating prepared DataFrame against "
        "existing Bronze table schema"
    )

    target_df = spark.table(table_name)

    source_schema = get_dataframe_schema(df)

    target_schema = get_dataframe_schema(target_df)

    # --------------------------------------------------
    # VALIDATE TOTAL COLUMN COUNT
    # --------------------------------------------------

    source_count = len(source_schema)

    target_count = len(target_schema)

    if source_count != target_count:

        raise ValueError(
            "FINAL_SCHEMA_COLUMN_COUNT_MISMATCH: "
            f"Prepared DataFrame columns: {source_count}. "
            f"Target table columns: {target_count}."
        )

    # --------------------------------------------------
    # VALIDATE COLUMN NAMES
    # --------------------------------------------------

    source_columns = set(source_schema.keys())

    target_columns = set(target_schema.keys())

    missing_columns = sorted(
        target_columns - source_columns
    )

    unexpected_columns = sorted(
        source_columns - target_columns
    )

    if missing_columns or unexpected_columns:

        raise ValueError(
            "FINAL_SCHEMA_COLUMN_NAME_MISMATCH: "
            f"Missing columns: {missing_columns}. "
            f"Unexpected columns: {unexpected_columns}."
        )

    # --------------------------------------------------
    # VALIDATE COLUMN DATATYPES
    # --------------------------------------------------

    datatype_mismatches = []

    for column_name in target_schema:

        source_type = source_schema[column_name]

        target_type = target_schema[column_name]

        if source_type != target_type:

            datatype_mismatches.append({
                "column": column_name,
                "source_type": source_type.simpleString(),
                "target_type": target_type.simpleString()
            })

    if datatype_mismatches:

        raise ValueError(
            "FINAL_SCHEMA_DATATYPE_MISMATCH: "
            f"{datatype_mismatches}"
        )

    logger.info(
        "Final Bronze schema validation successful"
    )

    return True


# ======================================================
# VALIDATE TARGET TABLE STATE
# ======================================================

def validate_target_table_state(
    spark,
    table_name,
    schema_result
):

    expected_exists = schema_result["table_exists"]

    actual_exists = table_exists(
        spark=spark,
        table_name=table_name
    )

    if expected_exists != actual_exists:

        raise RuntimeError(
            "TARGET_TABLE_STATE_CHANGED: "
            f"Target table: {table_name}. "
            f"Expected existence: {expected_exists}. "
            f"Actual existence: {actual_exists}. "
            "Target table state changed after "
            "schema validation. Retry the pipeline."
        )

    return actual_exists


# ======================================================
# CREATE BRONZE TABLE AND LOAD DATA
# ======================================================

def create_bronze_table(
    df,
    table_name
):

    logger.info(
        "Creating new Bronze Delta table"
    )

    logger.info(
        "Target table: %s",
        table_name
    )

    logger.info(
        "Business column count: %s",
        get_business_column_count(df)
    )

    logger.info(
        "Total column count: %s",
        len(df.columns)
    )

    logger.info(
        "Table schema: %s",
        df.schema.simpleString()
    )

    # --------------------------------------------------
    # CREATE TABLE AND LOAD DATA IN ONE DELTA WRITE
    # --------------------------------------------------
    #
    # Use "error" instead of "errorifexists" for
    # Spark Connect / Databricks serverless compatibility.
    #
    # This write must fail if the target already exists.
    # --------------------------------------------------

    (
        df.write
        .format("delta")
        .mode("error")
        .saveAsTable(table_name)
    )

    logger.info(
        "Bronze table created and data loaded: %s",
        table_name
    )

    return True


# ======================================================
# LOAD EXISTING BRONZE TABLE
# ======================================================

def load_existing_bronze_table(
    spark,
    df,
    table_name,
    write_mode
):

    logger.info(
        "Loading existing Bronze Delta table"
    )

    logger.info(
        "Target table: %s",
        table_name
    )

    logger.info(
        "Write mode: %s",
        write_mode
    )

    # --------------------------------------------------
    # VALIDATE TARGET TABLE FORMAT
    # --------------------------------------------------

    validate_delta_table(
        spark=spark,
        table_name=table_name
    )

    # --------------------------------------------------
    # VALIDATE FINAL PREPARED SCHEMA
    # --------------------------------------------------

    validate_bronze_table_schema(
        spark=spark,
        df=df,
        table_name=table_name
    )

    # --------------------------------------------------
    # MATCH EXISTING TABLE COLUMN ORDER
    # --------------------------------------------------

    target_columns = spark.table(table_name).columns

    ordered_df = df.select(
        *[
            "`" + column.replace("`", "``") + "`"
            for column in target_columns
        ]
    )

    # --------------------------------------------------
    # WRITE INTO EXISTING TABLE
    # --------------------------------------------------
    #
    # insertInto resolves columns by position.
    #
    # The DataFrame is explicitly ordered according
    # to the target table before writing.
    #
    # Existing table schema is preserved.
    # --------------------------------------------------

    (
        ordered_df.write
        .mode(write_mode)
        .insertInto(table_name)
    )

    logger.info(
        "Data loaded successfully into existing "
        "Bronze table: %s",
        table_name
    )

    return True


# ======================================================
# BUILD BRONZE LOAD RESULT
# ======================================================

def build_bronze_result(
    status,
    action,
    reason,
    message,
    table_name,
    write_mode,
    table_existed_before_write,
    start_time,
    start_counter
):

    end_time = utc_now()

    duration_seconds = round(
        time.perf_counter() - start_counter,
        3
    )

    return {
        "status": status,
        "action": action,
        "reason": reason,
        "message": message,
        "table_name": table_name,
        "write_mode": write_mode,
        "table_existed_before_write": (
            table_existed_before_write
        ),
        "start_time": start_time,
        "end_time": end_time,
        "duration_seconds": duration_seconds
    }


# ======================================================
# MAIN BRONZE LOADING METHOD
# ======================================================

def load_bronze(
    spark,
    df,
    runtime_config,
    schema_result=None
):

    start_time = utc_now()

    start_counter = time.perf_counter()

    pipeline_name = get_pipeline_name(runtime_config)

    bronze_config = get_bronze_config(runtime_config)

    table_name = get_bronze_table(runtime_config)

    write_mode = validate_write_mode(
        bronze_config.get("write_mode", "append")
    )

    logger.info(
        "========================================"
    )

    logger.info(
        "Starting Bronze ingestion"
    )

    logger.info(
        "Pipeline: %s",
        pipeline_name
    )

    logger.info(
        "Target table: %s",
        table_name
    )

    logger.info(
        "Configured write mode: %s",
        write_mode
    )

    # ==================================================
    # CHECK WHETHER BRONZE IS ENABLED
    # ==================================================

    if not is_bronze_enabled(runtime_config):

        logger.warning(
            "Bronze loading is disabled"
        )

        return build_bronze_result(
            status="SKIPPED",
            action="SKIP",
            reason="BRONZE_DISABLED",
            message=(
                "Bronze loading is disabled "
                "in pipeline configuration."
            ),
            table_name=table_name,
            write_mode=write_mode,
            table_existed_before_write=None,
            start_time=start_time,
            start_counter=start_counter
        )

    # ==================================================
    # REQUIRE SCHEMA MANAGER DECISION
    # ==================================================

    if schema_result is None:

        raise ValueError(
            "SCHEMA_DECISION_MISSING: "
            "Schema validation must be completed "
            "before Bronze loading."
        )

    schema_action = validate_schema_action(
        schema_result["action"]
    )

    if schema_result["table_name"] != table_name:

        raise ValueError(
            "SCHEMA_TARGET_MISMATCH: "
            "Schema validation target does not "
            "match the configured Bronze table."
        )

    logger.info(
        "Schema manager action: %s",
        schema_action
    )

    logger.info(
        "Schema manager reason: %s",
        schema_result["reason"]
    )

    # ==================================================
    # HANDLE SCHEMA VALIDATION SKIP
    # ==================================================
    #
    # Case 1.3: Mapping column count mismatch
    # Case 1.4: Column mapping missing
    # Case 2.2: Target column count mismatch
    #
    # No table creation or data loading is performed.
    # ==================================================

    if schema_action == "SKIP":

        logger.warning(
            "Bronze loading skipped"
        )

        logger.warning(
            "Skip reason: %s",
            schema_result["reason"]
        )

        logger.warning(
            "Skip message: %s",
            schema_result["message"]
        )

        return build_bronze_result(
            status="SKIPPED",
            action="SKIP",
            reason=schema_result["reason"],
            message=schema_result["message"],
            table_name=table_name,
            write_mode=write_mode,
            table_existed_before_write=(
                schema_result["table_exists"]
            ),
            start_time=start_time,
            start_counter=start_counter
        )

    # ==================================================
    # VALIDATE PREPARED DATAFRAME
    # ==================================================

    if df is None:

        raise ValueError(
            "BRONZE_DATAFRAME_MISSING: "
            "Prepared Bronze DataFrame was not provided."
        )

    if get_business_column_count(df) == 0:

        raise ValueError(
            "BRONZE_BUSINESS_COLUMNS_MISSING: "
            "Prepared DataFrame contains "
            "no business columns."
        )

    # ==================================================
    # VALIDATE TARGET TABLE STATE
    # ==================================================

    target_exists = validate_target_table_state(
        spark=spark,
        table_name=table_name,
        schema_result=schema_result
    )

    # ==================================================
    # CASE 1.1: CREATE TABLE USING AUTOMATIC SCHEMA
    # ==================================================
    #
    # Table exists: No
    # Auto detect: True
    # Column mapping: Not required
    # ==================================================

    if schema_action == "CREATE_AUTO":

        if target_exists:

            raise RuntimeError(
                "CREATE_AUTO cannot be executed "
                "because the target table exists."
            )

        logger.info(
            "CASE 1.1: Creating table using "
            "automatically detected source schema"
        )

        create_bronze_table(
            df=df,
            table_name=table_name
        )

        action = "AUTO_SCHEMA_CREATED"

        reason = "AUTO_SCHEMA_CREATED"

        message = (
            "Bronze Delta table created using "
            "automatically detected source schema. "
            "Data loaded successfully."
        )

    # ==================================================
    # CASE 1.2: CREATE TABLE USING COLUMN MAPPING
    # ==================================================
    #
    # Table exists: No
    # Auto detect: False
    # Column mapping: Provided
    # File and mapping column counts: Matching
    # ==================================================

    elif schema_action == "CREATE_MAPPED":

        if target_exists:

            raise RuntimeError(
                "CREATE_MAPPED cannot be executed "
                "because the target table exists."
            )

        logger.info(
            "CASE 1.2: Creating table using "
            "configured column mapping"
        )

        create_bronze_table(
            df=df,
            table_name=table_name
        )

        action = "MAPPED_SCHEMA_CREATED"

        reason = "MAPPED_SCHEMA_CREATED"

        message = (
            "Bronze Delta table created using "
            "configured column mapping. "
            "Data loaded successfully."
        )

    # ==================================================
    # CASE 2.1: LOAD EXISTING TARGET TABLE
    # ==================================================
    #
    # Table exists: Yes
    # Auto detect: Either
    # Column mapping: Not required
    # File and table column counts: Matching
    # ==================================================

    elif schema_action == "LOAD_EXISTING":

        if not target_exists:

            raise RuntimeError(
                "LOAD_EXISTING cannot be executed "
                "because the target table does not exist."
            )

        logger.info(
            "CASE 2.1: Loading data using "
            "existing target table schema"
        )

        load_existing_bronze_table(
            spark=spark,
            df=df,
            table_name=table_name,
            write_mode=write_mode
        )

        action = "EXISTING_TABLE_LOADED"

        reason = "EXISTING_SCHEMA_MATCHED"

        message = (
            "Source data successfully loaded "
            "using existing Bronze table schema."
        )

    else:

        raise ValueError(
            f"Unexpected schema action: {schema_action}"
        )

    # ==================================================
    # BUILD SUCCESS RESULT
    # ==================================================

    result = build_bronze_result(
        status="SUCCESS",
        action=action,
        reason=reason,
        message=message,
        table_name=table_name,
        write_mode=write_mode,
        table_existed_before_write=target_exists,
        start_time=start_time,
        start_counter=start_counter
    )

    # ==================================================
    # LOG BRONZE EXECUTION SUMMARY
    # ==================================================

    logger.info(
        "========================================"
    )

    logger.info(
        "Bronze ingestion completed successfully"
    )

    logger.info(
        "Pipeline: %s",
        pipeline_name
    )

    logger.info(
        "Target table: %s",
        table_name
    )

    logger.info(
        "Action: %s",
        result["action"]
    )

    logger.info(
        "Status: %s",
        result["status"]
    )

    logger.info(
        "Duration seconds: %s",
        result["duration_seconds"]
    )

    logger.info(
        "========================================"
    )

    return result

# ======================================================
# START KAFKA BRONZE STREAMING QUERY
# ======================================================

def load_bronze_stream(spark, bronze_df, runtime_config):
    """Start the Delta streaming sink and return its StreamingQuery."""
    from framework.checkpoint_manager import resolve_streaming_checkpoint

    pipeline = runtime_config["pipeline"]
    source = pipeline["source"]
    streaming = pipeline["streaming"]

    if source.get("type") != "kafka" or source.get("execution_mode") != "streaming":
        raise ValueError("Kafka streaming execution mode is required")

    if not is_bronze_enabled(runtime_config) or not streaming.get("enabled"):
        raise ValueError("Bronze and streaming must be enabled")

    if not bronze_df.isStreaming:
        raise ValueError("Expected a streaming DataFrame")

    if get_bronze_config(runtime_config).get("write_mode") != "append":
        raise ValueError("Streaming Bronze write mode must be append")

    if streaming.get("output_mode") != "append":
        raise ValueError("Streaming output mode must be append")

    trigger = streaming["trigger"]
    trigger_type = trigger.get("type")
    if trigger_type not in ("processing_time", "available_now"):
        raise ValueError("Unsupported streaming trigger type")
    checkpoint_path = resolve_streaming_checkpoint(runtime_config)
    bronze_table = get_bronze_table(runtime_config)
    quoted_table = quote_table_name(bronze_table)

    if table_exists(spark, bronze_table):
        validate_delta_table(spark, bronze_table)
        validate_bronze_table_schema(spark, bronze_df, bronze_table)

    logger.info(
        "Starting Bronze streaming query | Table: %s | Trigger: %s | Checkpoint: %s",
        bronze_table, trigger, checkpoint_path
    )

    writer = (
        bronze_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
    )
    if trigger_type == "processing_time":
        writer = writer.trigger(processingTime=trigger["interval"])
    else:
        writer = writer.trigger(availableNow=True)
    return writer.toTable(quoted_table)
