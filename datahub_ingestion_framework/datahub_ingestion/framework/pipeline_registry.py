import logging

'''
datahub.audit.pipeline_registry
datahub.audit.pipeline_registration_log
'''
from framework.audit_manager import (
    utc_now,
    create_delta_table,
    merge_audit_record,
    validate_table_name
)

logger = logging.getLogger(__name__)


REGISTRY_SCHEMA = {
    "pipeline_name": "STRING",
    "config_file": "STRING",
    "config_path": "STRING",
    "config_hash": "STRING",
    "config_version": "BIGINT",
    "job_id": "BIGINT",
    "job_name": "STRING",
    "notebook_path": "STRING",
    "registered_environment_path": "STRING",
    "registered_pipeline_path": "STRING",
    "enabled": "BOOLEAN",
    "registration_status": "STRING",
    "registered_at": "TIMESTAMP",
    "last_refreshed_at": "TIMESTAMP",
    "last_checked_at": "TIMESTAMP",
    "error_message": "STRING"
}


REGISTRATION_LOG_SCHEMA = {
    "registration_run_id": "STRING",
    "pipeline_name": "STRING",
    "config_file": "STRING",
    "job_id": "BIGINT",
    "action": "STRING",
    "old_config_hash": "STRING",
    "new_config_hash": "STRING",
    "status": "STRING",
    "start_time": "TIMESTAMP",
    "end_time": "TIMESTAMP",
    "duration_seconds": "DOUBLE",
    "error_message": "STRING"
}


def initialize_registry_tables(
    spark,
    environment_config
):

    deployment = environment_config["deployment"]

    create_delta_table(
        spark=spark,
        table_name=deployment["registry_table"],
        schema=REGISTRY_SCHEMA
    )

    create_delta_table(
        spark=spark,
        table_name=deployment["registration_log_table"],
        schema=REGISTRATION_LOG_SCHEMA
    )

    logger.info(
        "Pipeline registry tables initialized"
    )


def get_registered_pipeline(
    spark,
    environment_config,
    pipeline_name
):

    table_name = validate_table_name(
        environment_config["deployment"]["registry_table"]
    )

    result = spark.sql(
        f"""
        SELECT *
        FROM {table_name}
        WHERE pipeline_name = :pipeline_name
        """,
        args={
            "pipeline_name": pipeline_name
        }
    ).first()

    if result is None:
        return None

    return result.asDict()


def get_all_registered_pipelines(
    spark,
    environment_config
):

    table_name = validate_table_name(
        environment_config["deployment"]["registry_table"]
    )

    return [
        row.asDict()
        for row in spark.table(table_name).collect()
    ]


def save_pipeline_registration(
    spark,
    environment_config,
    registration_record
):

    registration_record["last_checked_at"] = utc_now()

    merge_audit_record(
        spark=spark,
        table_name=environment_config["deployment"][
            "registry_table"
        ],
        schema=REGISTRY_SCHEMA,
        record=registration_record,
        key_columns=["pipeline_name"]
    )


def log_registration_event(
    spark,
    environment_config,
    event
):

    merge_audit_record(
        spark=spark,
        table_name=environment_config["deployment"][
            "registration_log_table"
        ],
        schema=REGISTRATION_LOG_SCHEMA,
        record=event,
        key_columns=[
            "registration_run_id",
            "config_file"
        ]
    )