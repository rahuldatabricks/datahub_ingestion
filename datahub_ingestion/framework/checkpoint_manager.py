"""
DataHub Ingestion Framework
Module: Checkpoint Manager

Current implementation:
    1. Initialize watermark control table
    2. Register pipeline watermark configuration
    3. Retrieve current watermark
    4. Initialize Kafka offset control table
    5. Retrieve Kafka partition checkpoint offsets
    6. Update Kafka partition offsets after successful Bronze ingestion

Future implementation:
    1. File checkpoint tracking
    2. Incremental watermark advancement
    3. Safe pipeline restart for file ingestion
"""

import logging

from framework.audit_manager import (
    utc_now,
    create_delta_table,
    merge_audit_record,
    validate_table_name
)


logger = logging.getLogger(__name__)


# ============================================================
# 1. Watermark table schema
# ============================================================

WATERMARK_SCHEMA = {
    "pipeline_name": "STRING",
    "source_path": "STRING",
    "checkpoint_strategy": "STRING",
    "watermark_column": "STRING",
    "watermark_value": "STRING",
    "watermark_data_type": "STRING",
    "last_successful_run_id": "STRING",
    "last_successful_run_time": "TIMESTAMP",
    "status": "STRING",
    "created_at": "TIMESTAMP",
    "updated_at": "TIMESTAMP"
}


# ============================================================
# 2. Initialize watermark table
# ============================================================

def initialize_watermark_table(
    spark,
    runtime_config
):

    checkpoint_config = (
        runtime_config["pipeline"]["checkpoint"]
    )

    if not checkpoint_config["enabled"]:

        logger.info(
            "Checkpoint management is disabled"
        )

        return {
            "status": "SKIPPED"
        }

    table_name = (
        runtime_config["resources"]["watermark_table"]
    )

    create_delta_table(
        spark=spark,
        table_name=table_name,
        schema=WATERMARK_SCHEMA
    )

    logger.info(
        "Watermark control table initialized: %s",
        table_name
    )

    return {
        "status": "SUCCESS",
        "table_name": table_name
    }


# ============================================================
# 3. Register pipeline watermark
# ============================================================

def register_pipeline_watermark(
    spark,
    runtime_config
):

    pipeline_config = runtime_config["pipeline"]

    checkpoint_config = pipeline_config["checkpoint"]

    if not checkpoint_config["enabled"]:

        return

    pipeline_name = (
        pipeline_config["pipeline"]["name"]
    )

    strategy = checkpoint_config["strategy"]

    current_time = utc_now()

    record = {
        "pipeline_name": pipeline_name,
        "source_path": (
            runtime_config["resources"]["source_path"]
        ),
        "checkpoint_strategy": strategy,
        "watermark_column": None,
        "watermark_value": None,
        "watermark_data_type": None,
        "last_successful_run_id": None,
        "last_successful_run_time": None,
        "status": "NOT_APPLICABLE",
        "created_at": current_time,
        "updated_at": current_time
    }

    # Insert only when the pipeline is not registered.
    # Never reset an existing watermark.

    merge_audit_record(
        spark=spark,
        table_name=(
            runtime_config["resources"]["watermark_table"]
        ),
        schema=WATERMARK_SCHEMA,
        record=record,
        key_columns=["pipeline_name"],
        update_existing=False
    )

    logger.info(
        "Watermark registration checked: %s | Strategy: %s",
        pipeline_name,
        strategy
    )


# ============================================================
# 4. Retrieve current watermark
# ============================================================

def get_watermark(
    spark,
    runtime_config
):

    if not runtime_config["pipeline"]["checkpoint"]["enabled"]:

        return None

    table_name = validate_table_name(
        runtime_config["resources"]["watermark_table"]
    )

    pipeline_name = (
        runtime_config["pipeline"]["pipeline"]["name"]
    )

    query = f"""
        SELECT *
        FROM {table_name}
        WHERE pipeline_name = :pipeline_name
    """

    result = spark.sql(
        query,
        args={
            "pipeline_name": pipeline_name
        }
    ).first()

    if result is None:

        return None

    return result.asDict()


KAFKA_OFFSET_SCHEMA = {
    "pipeline_name": "STRING",
    "connection_name": "STRING",
    "topic": "STRING",
    "partition_id": "INT",
    "next_offset": "BIGINT",
    "last_successful_run_id": "STRING",
    "last_successful_run_time": "TIMESTAMP",
    "created_at": "TIMESTAMP",
    "updated_at": "TIMESTAMP"
}


def initialize_kafka_offset_table(spark, runtime_config):
    checkpoint_config = runtime_config["pipeline"]["checkpoint"]
    if not checkpoint_config["enabled"]:
        raise ValueError("Kafka checkpoint management must be enabled")
    if checkpoint_config["strategy"] != "kafka_offset":
        raise ValueError("Invalid Kafka checkpoint strategy")

    table_name = runtime_config["resources"]["kafka_offset_table"]

    create_delta_table(
        spark=spark,
        table_name=table_name,
        schema=KAFKA_OFFSET_SCHEMA
    )

    logger.info(
        "Kafka offset control table initialized: %s",
        table_name
    )

    return {
        "status": "SUCCESS",
        "table_name": table_name
    }


def get_kafka_offsets(spark, runtime_config):
    pipeline_config = runtime_config["pipeline"]
    source = pipeline_config["source"]

    table_name = validate_table_name(
        runtime_config["resources"]["kafka_offset_table"]
    )

    query = f"""
        SELECT partition_id, next_offset
        FROM {table_name}
        WHERE pipeline_name = :pipeline_name
          AND connection_name = :connection_name
          AND topic = :topic
    """

    rows = spark.sql(
        query,
        args={
            "pipeline_name": pipeline_config["pipeline"]["name"],
            "connection_name": source["connection"],
            "topic": source["topic"]
        }
    ).collect()

    offsets = {}
    for row in rows:
        partition_id = row["partition_id"]
        next_offset = row["next_offset"]

        if partition_id is None or next_offset is None:
            raise RuntimeError("Invalid Kafka checkpoint record")

        if partition_id < 0 or next_offset < 0:
            raise RuntimeError("Invalid Kafka checkpoint offset")

        if partition_id in offsets:
            raise RuntimeError(
                f"Duplicate Kafka checkpoint for partition: {partition_id}"
            )

        offsets[partition_id] = next_offset

    logger.info("Retrieved Kafka checkpoint offsets: %s", offsets)

    return offsets


def update_kafka_offsets(
    spark,
    runtime_config,
    run_id,
    ending_offsets
):
    pipeline_config = runtime_config["pipeline"]
    source = pipeline_config["source"]

    if not pipeline_config["checkpoint"]["enabled"]:
        raise ValueError("Kafka checkpoint management must be enabled")

    if pipeline_config["checkpoint"]["strategy"] != "kafka_offset":
        raise ValueError("Invalid Kafka checkpoint strategy")

    if not ending_offsets:
        return {
            "status": "SKIPPED",
            "partitions_updated": 0
        }

    table_name = validate_table_name(
        runtime_config["resources"]["kafka_offset_table"]
    )

    current_offsets = get_kafka_offsets(spark, runtime_config)
    current_time = utc_now()
    records = []

    for partition_id, next_offset in ending_offsets.items():
        partition_id = int(partition_id)
        next_offset = int(next_offset)

        if partition_id < 0 or next_offset < 0:
            raise ValueError("Invalid Kafka partition or offset")

        if next_offset < current_offsets.get(partition_id, 0):
            raise RuntimeError(
                f"Kafka checkpoint cannot move backwards: {partition_id}"
            )

        records.append((
            pipeline_config["pipeline"]["name"],
            source["connection"],
            source["topic"],
            partition_id,
            next_offset,
            run_id,
            current_time,
            current_time,
            current_time
        ))

    schema = ", ".join(
        f"{column} {data_type}"
        for column, data_type in KAFKA_OFFSET_SCHEMA.items()
    )

    offsets_df = spark.createDataFrame(
        records,
        schema=schema
    )

    spark.sql(
        f"""
        MERGE INTO {table_name} AS target
        USING {{source_df}} AS source
        ON target.pipeline_name = source.pipeline_name
           AND target.connection_name = source.connection_name
           AND target.topic = source.topic
           AND target.partition_id = source.partition_id
        WHEN MATCHED
             AND source.next_offset >= target.next_offset
        THEN UPDATE SET
            target.next_offset = source.next_offset,
            target.last_successful_run_id = source.last_successful_run_id,
            target.last_successful_run_time = source.last_successful_run_time,
            target.updated_at = source.updated_at
        WHEN NOT MATCHED THEN INSERT *
        """,
        source_df=offsets_df
    )

    logger.info(
        "Kafka checkpoint offsets updated: %s",
        ending_offsets
    )

    return {
        "status": "SUCCESS",
        "partitions_updated": len(records)
    }


# ============================================================
# Resolve Spark Structured Streaming checkpoint location
# ============================================================

def resolve_streaming_checkpoint(runtime_config):
    from pathlib import PurePosixPath

    pipeline_config = runtime_config["pipeline"]
    source = pipeline_config["source"]
    checkpoint = pipeline_config["checkpoint"]

    if source.get("type") != "kafka" or source.get("execution_mode") != "streaming":
        raise ValueError("Kafka streaming execution mode is required")

    if not checkpoint.get("enabled"):
        raise ValueError("Streaming checkpoint must be enabled")

    if checkpoint.get("strategy") != "structured_streaming":
        raise ValueError("Invalid streaming checkpoint strategy")

    checkpoint_path = runtime_config["resources"]["streaming_checkpoint_path"]
    checkpoint_root = runtime_config["environment"]["volumes"]["checkpoints"]
    pipeline_name = pipeline_config["pipeline"]["name"]

    if not isinstance(checkpoint_path, str) or not checkpoint_path:
        raise ValueError("Streaming checkpoint path is required")

    root = PurePosixPath(checkpoint_root)
    path = PurePosixPath(checkpoint_path)

    if (root.parts[:2] != ("/", "Volumes") or len(root.parts) < 5
            or ".." in root.parts or ".." in path.parts):
        raise ValueError("Streaming checkpoint must use a Unity Catalog Volume")

    if not pipeline_name or pipeline_name in (".", "..") or "/" in pipeline_name:
        raise ValueError("Invalid pipeline name for streaming checkpoint")

    if path != root / pipeline_name / "streaming":
        raise ValueError("Streaming checkpoint must use the stable pipeline path")

    logger.info("Streaming checkpoint location: %s", path)

    return str(path)
