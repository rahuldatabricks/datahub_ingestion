"""
DataHub Ingestion Framework
Module: Checkpoint Manager

Current implementation:
    1. Initialize watermark control table
    2. Register pipeline watermark configuration
    3. Retrieve current watermark

Future implementation:
    1. File checkpoint tracking
    2. Incremental watermark advancement
    3. Safe pipeline restart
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