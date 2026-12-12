"""
DataHub Ingestion Framework
Module: Audit Manager

Responsibilities:
    1. Initialize audit tables
    2. Maintain pipeline execution audit
    3. Maintain step-level audit
    4. Maintain file processing audit

    +---------------------------+----------------------------------+
    | Function                  | Responsibility                   |
    +---------------------------+----------------------------------+
    | utc_now()                 | Generate UTC timestamp           |
    | validate_table_name()     | Validate table identifiers       |
    | is_audit_enabled()        | Check YAML audit flag            |
    | create_delta_table()      | Create managed Delta table       |
    | initialize_audit_tables() | Initialize three audit tables    |
    | merge_audit_record()      | Insert or update audit record    |
    | log_pipeline_start()      | Record pipeline RUNNING          |
    | log_pipeline_end()        | Record final pipeline status     |
    | log_step()                | Maintain individual step audit   |
    | log_file_processing()     | Maintain individual file audit   |
    +---------------------------+----------------------------------+
"""

import re
import logging

from datetime import datetime, timezone


logger = logging.getLogger(__name__)


# ============================================================
# 1. Audit table schema definitions
# ============================================================

EXECUTION_SCHEMA = {
    "run_id": "STRING",
    "pipeline_name": "STRING",
    "status": "STRING",
    "start_time": "TIMESTAMP",
    "end_time": "TIMESTAMP",
    "duration_seconds": "DOUBLE",
    "files_discovered": "BIGINT",
    "records_loaded": "BIGINT",
    "bronze_table": "STRING",
    "failed_step": "STRING",
    "error_message": "STRING",
    "updated_at": "TIMESTAMP"
}


STEP_SCHEMA = {
    "run_id": "STRING",
    "pipeline_name": "STRING",
    "step_number": "INT",
    "step_name": "STRING",
    "status": "STRING",
    "start_time": "TIMESTAMP",
    "end_time": "TIMESTAMP",
    "duration_seconds": "DOUBLE",
    "error_message": "STRING",
    "updated_at": "TIMESTAMP"
}


FILE_SCHEMA = {
    "run_id": "STRING",
    "pipeline_name": "STRING",
    "file_name": "STRING",
    "file_path": "STRING",
    "file_size_bytes": "BIGINT",
    "file_extension": "STRING",
    "file_modified_time": "TIMESTAMP",
    "status": "STRING",
    "records_loaded": "BIGINT",
    "target_table": "STRING",
    "processing_start_time": "TIMESTAMP",
    "processing_end_time": "TIMESTAMP",
    "error_message": "STRING",
    "updated_at": "TIMESTAMP"
}


# ============================================================
# 2. Retrieve current UTC timestamp
# ============================================================

def utc_now():

    return datetime.now(timezone.utc)


# ============================================================
# 3. Validate fully qualified table name
# ============================================================

def validate_table_name(table_name):

    parts = table_name.split(".")

    if len(parts) != 3:

        raise ValueError(
            f"Invalid audit table name: {table_name}"
        )

    for part in parts:

        if not re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]*",
            part
        ):

            raise ValueError(
                f"Invalid table identifier: {part}"
            )

    return ".".join(
        f"`{part}`"
        for part in parts
    )


# ============================================================
# 4. Check whether auditing is enabled
# ============================================================

def is_audit_enabled(runtime_config):

    return runtime_config["pipeline"]["audit"]["enabled"]


# ============================================================
# 5. Generic Delta table creation
# ============================================================

def create_delta_table(
    spark,
    table_name,
    schema
):

    safe_table_name = validate_table_name(
        table_name
    )

    column_definitions = ",\n".join(
        f"`{column}` {data_type}"
        for column, data_type in schema.items()
    )

    create_sql = f"""
        CREATE TABLE IF NOT EXISTS {safe_table_name}
        (
            {column_definitions}
        )
        USING DELTA
    """

    spark.sql(create_sql)

    logger.info(
        "Audit table initialized: %s",
        table_name
    )


# ============================================================
# 6. Initialize audit tables
# ============================================================

def initialize_audit_tables(
    spark,
    runtime_config
):

    if not is_audit_enabled(runtime_config):

        logger.info("Auditing is disabled")

        return {
            "status": "SKIPPED"
        }

    resources = runtime_config["resources"]

    audit_tables = [
        (
            resources["execution_log_table"],
            EXECUTION_SCHEMA
        ),
        (
            resources["step_log_table"],
            STEP_SCHEMA
        ),
        (
            resources["file_log_table"],
            FILE_SCHEMA
        )
    ]

    initialized_tables = []

    for table_name, schema in audit_tables:

        create_delta_table(
            spark=spark,
            table_name=table_name,
            schema=schema
        )

        initialized_tables.append(
            table_name
        )

    return {
        "status": "SUCCESS",
        "tables": initialized_tables
    }


# ============================================================
# 7. Generic Delta MERGE operation
# ============================================================

def merge_audit_record(
    spark,
    table_name,
    schema,
    record,
    key_columns,
    update_existing=True
):

    safe_table_name = validate_table_name(
        table_name
    )

    unknown_columns = set(record) - set(schema)

    if unknown_columns:

        raise ValueError(
            f"Unknown audit columns: {unknown_columns}"
        )

    for key in key_columns:

        if key not in schema or record.get(key) is None:

            raise ValueError(
                f"Invalid audit key: {key}"
            )

    # Use SQL parameter markers instead of directly
    # inserting record values into the SQL statement.

    parameters = {
        column: record[column]
        for column in schema
        if record.get(column) is not None
    }

    source_columns = ",\n".join(
        f"CAST(:{column} AS {data_type}) AS `{column}`"
        if column in parameters else f"CAST(NULL AS {data_type}) AS `{column}`"
        for column, data_type in schema.items()
    )

    merge_condition = " AND ".join(
        f"target.`{column}` = source.`{column}`"
        for column in key_columns
    )

    update_columns = [
        column
        for column in record
        if column not in key_columns
    ]

    update_clause = ""

    if update_existing and update_columns:

        update_assignments = ",\n".join(
            f"target.`{column}` = source.`{column}`"
            for column in update_columns
        )

        update_clause = f"""
            WHEN MATCHED THEN
            UPDATE SET
                {update_assignments}
        """

    insert_columns = ", ".join(
        f"`{column}`"
        for column in schema
    )

    insert_values = ", ".join(
        f"source.`{column}`"
        for column in schema
    )

    merge_sql = f"""
        MERGE INTO {safe_table_name} AS target

        USING (
            SELECT
                {source_columns}
        ) AS source

        ON {merge_condition}

        {update_clause}

        WHEN NOT MATCHED THEN
        INSERT (
            {insert_columns}
        )
        VALUES (
            {insert_values}
        )
    """

    spark.sql(
        merge_sql,
        args=parameters
    )


# ============================================================
# 8. Pipeline start audit
# ============================================================

def log_pipeline_start(
    spark,
    runtime_config,
    run_id,
    start_time
):

    if not is_audit_enabled(runtime_config):

        return

    pipeline_name = (
        runtime_config["pipeline"]["pipeline"]["name"]
    )

    resources = runtime_config["resources"]

    record = {
        "run_id": run_id,
        "pipeline_name": pipeline_name,
        "status": "RUNNING",
        "start_time": start_time,
        "end_time": None,
        "duration_seconds": None,
        "files_discovered": 0,
        "records_loaded": None,
        "bronze_table": resources["bronze_table"],
        "failed_step": None,
        "error_message": None,
        "updated_at": utc_now()
    }

    merge_audit_record(
        spark=spark,
        table_name=resources["execution_log_table"],
        schema=EXECUTION_SCHEMA,
        record=record,
        key_columns=["run_id"]
    )

    logger.info(
        "Pipeline start audit recorded: %s",
        run_id
    )


# ============================================================
# 9. Pipeline completion audit
# ============================================================

def log_pipeline_end(
    spark,
    runtime_config,
    pipeline_result
):

    if not is_audit_enabled(runtime_config):

        return

    record = {
        "run_id": pipeline_result["run_id"],
        "pipeline_name": pipeline_result["pipeline_name"],
        "status": pipeline_result["status"],
        "start_time": pipeline_result["start_time"],
        "end_time": pipeline_result["end_time"],
        "duration_seconds": pipeline_result["duration_seconds"],
        "files_discovered": pipeline_result.get(
            "files_discovered", 0
        ),
        "records_loaded": pipeline_result.get(
            "records_loaded"
        ),
        "bronze_table": pipeline_result.get(
            "bronze_table"
        ),
        "failed_step": pipeline_result.get(
            "failed_step"
        ),
        "error_message": pipeline_result.get(
            "error_message"
        ),
        "updated_at": utc_now()
    }

    merge_audit_record(
        spark=spark,
        table_name=(
            runtime_config["resources"]["execution_log_table"]
        ),
        schema=EXECUTION_SCHEMA,
        record=record,
        key_columns=["run_id"]
    )

    logger.info(
        "Pipeline completion audit recorded: %s | %s",
        record["run_id"],
        record["status"]
    )


# ============================================================
# 10. Step-level audit
# ============================================================

def log_step(
    spark,
    runtime_config,
    run_id,
    step_result
):

    if not is_audit_enabled(runtime_config):

        return

    record = {
        "run_id": run_id,
        "pipeline_name": (
            runtime_config["pipeline"]["pipeline"]["name"]
        ),
        "step_number": step_result["step_number"],
        "step_name": step_result["step_name"],
        "status": step_result["status"],
        "start_time": step_result["start_time"],
        "end_time": step_result.get("end_time"),
        "duration_seconds": step_result.get(
            "duration_seconds"
        ),
        "error_message": step_result.get(
            "error_message"
        ),
        "updated_at": utc_now()
    }

    merge_audit_record(
        spark=spark,
        table_name=(
            runtime_config["resources"]["step_log_table"]
        ),
        schema=STEP_SCHEMA,
        record=record,
        key_columns=[
            "run_id",
            "step_number"
        ]
    )

    logger.info(
        "Step audit recorded: %s | %s",
        record["step_name"],
        record["status"]
    )


# ============================================================
# 11. File processing audit
# ============================================================

def log_file_processing(
    spark,
    runtime_config,
    run_id,
    file_metadata,
    status,
    records_loaded=None,
    processing_start_time=None,
    processing_end_time=None,
    error_message=None
):

    if not is_audit_enabled(runtime_config):

        return

    record = {
        "run_id": run_id,
        "pipeline_name": (
            runtime_config["pipeline"]["pipeline"]["name"]
        ),
        "file_name": file_metadata["file_name"],
        "file_path": file_metadata["file_path"],
        "file_size_bytes": file_metadata["file_size"],
        "file_extension": file_metadata["file_extension"],
        "file_modified_time": (
            file_metadata["modification_time"]
        ),
        "status": status,
        "records_loaded": records_loaded,
        "target_table": (
            runtime_config["resources"]["bronze_table"]
        ),
        "processing_end_time": processing_end_time,
        "error_message": error_message,
        "updated_at": utc_now()
    }

    if processing_start_time is not None:

        record["processing_start_time"] = (
            processing_start_time
        )

    merge_audit_record(
        spark=spark,
        table_name=(
            runtime_config["resources"]["file_log_table"]
        ),
        schema=FILE_SCHEMA,
        record=record,
        key_columns=[
            "run_id",
            "file_path"
        ]
    )

    logger.info(
        "File audit recorded: %s | %s",
        file_metadata["file_name"],
        status
    )

# ============================================================
# 12. Kafka streaming progress audit
# ============================================================

STREAMING_PROGRESS_SCHEMA = {
    "pipeline_name": "STRING",
    "run_id": "STRING",
    "query_id": "STRING",
    "batch_id": "BIGINT",
    "topic": "STRING",
    "start_offsets": "STRING",
    "end_offsets": "STRING",
    "records_processed": "BIGINT",
    "input_rows_per_second": "DOUBLE",
    "processed_rows_per_second": "DOUBLE",
    "processing_duration_ms": "BIGINT",
    "status": "STRING",
    "created_at": "TIMESTAMP",
    "event_id": "STRING",
    "trigger_type": "STRING",
    "window_start_time": "TIMESTAMP",
    "window_end_time": "TIMESTAMP",
    "message": "STRING"
}


def initialize_streaming_audit_table(spark, runtime_config):
    if not is_audit_enabled(runtime_config):
        return {"status": "SKIPPED"}

    table_name = runtime_config["resources"]["streaming_progress_table"]
    create_delta_table(spark, table_name, STREAMING_PROGRESS_SCHEMA)
    existing = {field.name.lower() for field in spark.table(table_name).schema.fields}
    missing = {name: dtype for name, dtype in STREAMING_PROGRESS_SCHEMA.items()
               if name.lower() not in existing}
    if missing:
        columns = ", ".join(f"`{name}` {dtype}" for name, dtype in missing.items())
        spark.sql(f"ALTER TABLE {validate_table_name(table_name)} ADD COLUMNS ({columns})")
    return {"status": "SUCCESS", "table_name": table_name}


def log_streaming_progress(spark, runtime_config, run_id, progress):
    """Persist a completed, nonempty micro-batch progress event."""
    import json

    if not is_audit_enabled(runtime_config) or not progress:
        return

    if progress.get("batchId") is None or progress.get("numInputRows") is None:
        logger.warning("Skipping incomplete Spark progress event")
        return

    if int(progress["numInputRows"]) <= 0:
        return

    pipeline = runtime_config["pipeline"]
    sources = progress.get("sources", [])
    if len(sources) != 1:
        raise ValueError("Expected one Kafka streaming source")

    def serialize_offset(value):
        return value if isinstance(value, str) else json.dumps(value)

    event_end = datetime.fromisoformat(progress["timestamp"].replace("Z", "+00:00")) if progress.get("timestamp") else utc_now()
    from datetime import timedelta
    duration = progress.get("durationMs", {}).get("triggerExecution") or 0
    # Spark progress timestamp is the trigger start time.
    event_start = event_end
    event_end = event_start + timedelta(milliseconds=duration)
    record = {
        "event_id": f"batch:{progress['id']}:{progress['batchId']}",
        "trigger_type": pipeline["streaming"]["trigger"]["type"],
        "window_start_time": event_start,
        "window_end_time": event_end,
        "message": "Kafka micro-batch processed",
        "pipeline_name": pipeline["pipeline"]["name"],
        "run_id": run_id,
        "query_id": str(progress["id"]),
        "batch_id": int(progress["batchId"]),
        "topic": pipeline["source"]["topic"],
        "start_offsets": serialize_offset(sources[0].get("startOffset")),
        "end_offsets": serialize_offset(sources[0].get("endOffset")),
        "records_processed": int(progress["numInputRows"]),
        "input_rows_per_second": progress.get("inputRowsPerSecond"),
        "processed_rows_per_second": progress.get("processedRowsPerSecond"),
        "processing_duration_ms": progress.get("durationMs", {}).get("triggerExecution"),
        "status": "SUCCESS",
        "created_at": utc_now()
    }

    merge_audit_record(
        spark=spark,
        table_name=runtime_config["resources"]["streaming_progress_table"],
        schema=STREAMING_PROGRESS_SCHEMA,
        record=record,
        key_columns=["pipeline_name", "query_id", "batch_id"],
        update_existing=False
    )



def log_streaming_window(spark, runtime_config, run_id, query_id,
                         window_start, window_end, records, status,
                         event_key, message, offsets=None):
    """Persist a confirmed idle window or a reconciled run-level count."""
    import json

    if not is_audit_enabled(runtime_config):
        return
    pipeline = runtime_config["pipeline"]
    offset_text = (offsets if isinstance(offsets, str) else json.dumps(offsets)) if offsets is not None else None
    record = {
        "event_id": f"{run_id}:{event_key}",
        "pipeline_name": pipeline["pipeline"]["name"],
        "run_id": run_id,
        "query_id": str(query_id),
        "batch_id": None,
        "topic": pipeline["source"]["topic"],
        "trigger_type": pipeline["streaming"]["trigger"]["type"],
        "window_start_time": window_start,
        "window_end_time": window_end,
        "start_offsets": offset_text,
        "end_offsets": offset_text,
        "records_processed": int(records),
        "status": status,
        "message": message,
        "created_at": utc_now()
    }
    merge_audit_record(
        spark=spark,
        table_name=runtime_config["resources"]["streaming_progress_table"],
        schema=STREAMING_PROGRESS_SCHEMA,
        record=record,
        key_columns=["pipeline_name", "event_id"],
        update_existing=False
    )
    logger.info("Streaming audit: %s | records=%s | %s", status, records, message)
