# Databricks notebook source
# Databricks notebook source
import sys
import json
import uuid
import time
import logging
import importlib

from pathlib import Path
from datetime import datetime, timezone
from contextlib import contextmanager

from pyspark.sql import functions as F


# ======================================================
# DISCOVER PROJECT ROOT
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

    sys.path.insert(0, str(project_root))

importlib.invalidate_caches()


# ======================================================
# IMPORT PROJECT CONFIGURATION
# ======================================================

from bootstrap import (
    PROJECT_ROOT,
    CONFIG_DIRECTORY,
    ENVIRONMENT_CONFIG_PATH,
    initialize_project
)

initialize_project()


# ======================================================
# INITIALIZE PIPELINE EXECUTION
# ======================================================

run_id = str(uuid.uuid4())

pipeline_start_time = datetime.now(timezone.utc)

pipeline_start_counter = time.perf_counter()


# ======================================================
# INITIALIZE LOGGING
# ======================================================

logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s | "
        "%(levelname)s | "
        f"RUN_ID={run_id} | "
        "%(message)s"
    ),
    stream=sys.stdout,
    force=True
)

logger = logging.getLogger("bronze_pipeline")


# ======================================================
# IMPORT FRAMEWORK MODULES
# ======================================================

from framework.config_loader import (
    load_config,
    load_yaml
)

from framework.file_manager import (
    list_source_files
)

from framework.reader_factory import (
    read_files,
    read_kafka
)

from framework.schema_manager import (
    validate_raw_schema,
    prepare_bronze_dataframe
)

from framework.bronze_loader import (
    load_bronze
)

from framework.audit_manager import (
    initialize_audit_tables,
    is_audit_enabled,
    log_pipeline_start,
    log_pipeline_end,
    log_step,
    log_file_processing
)

from framework.checkpoint_manager import (
    initialize_watermark_table,
    register_pipeline_watermark,
    initialize_kafka_offset_table,
    get_kafka_offsets,
    update_kafka_offsets
)

from framework.config_version_manager import (
    generate_config_hash
)

from framework.pipeline_builder import (
    validate_job_config
)

from framework.pipeline_registry import (
    get_registered_pipeline
)


# ======================================================
# INITIALIZE EXECUTION VARIABLES
# ======================================================

runtime_config = None

pipeline_config = None

environment_config = None

resources = None

audit_ready = False

source_files = []

step_results = []

failed_step = None

bronze_write_attempted = False

bronze_write_completed = False

file_record_counts = {}

records_verified = False

processing_start_time = None

pipeline_execution_enabled = True

configuration_source = None

finalization_error = None

schema_validation = None

bronze_df = None


# ======================================================
# INITIALIZE PIPELINE RESULT
# ======================================================

pipeline_result = {

    "run_id": run_id,

    "pipeline_name": None,

    "status": "RUNNING",

    "start_time": pipeline_start_time,

    "end_time": None,

    "duration_seconds": None,

    "environment_config_path": None,

    "pipeline_config_path": None,

    "configuration_source": None,

    "config_hash": None,

    "config_version": None,

    "job_id": None,

    "files_discovered": 0,

    "source_size_bytes": 0,

    "records_loaded": None,

    "bronze_table": None,

    "schema_validation": None,

    "bronze_result": None,

    "failed_step": None,

    "error_message": None,

    "skip_reason": None
}


# ======================================================
# COMMON METHOD: CURRENT UTC TIME
# ======================================================

def utc_now():

    return datetime.now(timezone.utc)


# ======================================================
# COMMON METHOD: GET REGISTERED CONFIGURATION ROOT
# ======================================================

def get_registered_config_root():

    local_environment_config = load_yaml(
        ENVIRONMENT_CONFIG_PATH
    )

    deployment_config = local_environment_config.get(
        "deployment",
        {}
    )

    registered_directory = deployment_config.get(
        "registered_config_directory"
    )

    if not registered_directory:

        raise ValueError(
            "deployment.registered_config_directory "
            "is not configured"
        )

    registered_root = Path(
        registered_directory
    ).resolve()

    if not str(registered_root).startswith("/Volumes/"):

        raise ValueError(
            "Registered configuration directory "
            "must be located under /Volumes/"
        )

    return registered_root


# ======================================================
# COMMON METHOD: RESOLVE CONFIGURATION PATH
# ======================================================

def resolve_config_path(
    config_value,
    registered_config_root
):

    if not isinstance(config_value, str):

        raise ValueError(
            "Configuration path must be a string"
        )

    config_value = config_value.strip()

    if not config_value:

        raise ValueError(
            "Configuration path cannot be empty"
        )

    config_path = Path(config_value)

    # --------------------------------------------------
    # REGISTERED CONFIGURATION FROM VOLUME
    # --------------------------------------------------

    if config_path.is_absolute():

        resolved_path = config_path.resolve()

        if not resolved_path.is_relative_to(
            registered_config_root
        ):

            raise ValueError(
                "Absolute configuration path must be "
                "under the registered configuration root"
            )

    # --------------------------------------------------
    # MANUAL CONFIGURATION FROM WORKSPACE
    # --------------------------------------------------

    else:

        if (
            config_path.name != config_value
            or "\\" in config_value
        ):

            raise ValueError(
                "Workspace configuration must be "
                "provided as a filename only"
            )

        resolved_path = (
            Path(CONFIG_DIRECTORY)
            / config_path
        ).resolve()

        if not resolved_path.is_relative_to(
            Path(CONFIG_DIRECTORY).resolve()
        ):

            raise ValueError(
                "Invalid workspace configuration path"
            )

    if resolved_path.suffix.lower() not in {
        ".yaml",
        ".yml"
    }:

        raise ValueError(
            f"Invalid configuration extension: "
            f"{resolved_path}"
        )

    if not resolved_path.is_file():

        raise FileNotFoundError(
            f"Configuration file not found: "
            f"{resolved_path}"
        )

    return resolved_path


# ======================================================
# COMMON METHOD: VALIDATE CONFIGURATION PAIR
# ======================================================

def validate_config_pair(
    environment_path,
    pipeline_path,
    registered_config_root
):

    environment_registered = (
        environment_path.is_relative_to(
            registered_config_root
        )
    )

    pipeline_registered = (
        pipeline_path.is_relative_to(
            registered_config_root
        )
    )

    if environment_registered != pipeline_registered:

        raise ValueError(
            "Environment and pipeline configurations "
            "must both come from Workspace or both "
            "come from registered Volume snapshots"
        )

    if environment_registered:

        if environment_path.parent != pipeline_path.parent:

            raise ValueError(
                "Registered configuration files must "
                "belong to the same version directory"
            )

        if environment_path.name != "environment.yaml":

            raise ValueError(
                "Invalid registered environment filename"
            )

        if pipeline_path.name != "pipeline.yaml":

            raise ValueError(
                "Invalid registered pipeline filename"
            )

        relative_directory = (
            pipeline_path.parent.relative_to(
                registered_config_root
            )
        )

        if len(relative_directory.parts) != 2:

            raise ValueError(
                "Invalid registered configuration "
                "directory structure"
            )

        return "REGISTERED"

    return "WORKSPACE"


# ======================================================
# COMMON METHOD: PERSIST STEP AUDIT
# ======================================================

def persist_step(step_result):

    if audit_ready:

        log_step(
            spark=spark,
            runtime_config=runtime_config,
            run_id=run_id,
            step_result=step_result
        )


# ======================================================
# COMMON METHOD: EXECUTE AND AUDIT PIPELINE STEP
# ======================================================

@contextmanager
def execute_step(step_name):

    global failed_step

    step_number = len(step_results) + 1

    step_start_time = utc_now()

    step_start_counter = time.perf_counter()

    step_result = {

        "step_number": step_number,

        "step_name": step_name,

        "status": "RUNNING",

        "start_time": step_start_time,

        "end_time": None,

        "duration_seconds": None,

        "error_message": None
    }

    step_results.append(step_result)

    logger.info(
        "STEP %02d STARTED | %s",
        step_number,
        step_name
    )

    try:

        persist_step(step_result)

        yield step_result

        if step_result["status"] == "RUNNING":

            step_result["status"] = "SUCCESS"

        step_result["end_time"] = utc_now()

        step_result["duration_seconds"] = (
            time.perf_counter()
            - step_start_counter
        )

        persist_step(step_result)

        logger.info(
            "STEP %02d %s | %s | Duration: %.2f seconds",
            step_number,
            step_result["status"],
            step_name,
            step_result["duration_seconds"]
        )

    except Exception as error:

        failed_step = step_name

        step_result["status"] = "FAILED"

        step_result["end_time"] = utc_now()

        step_result["duration_seconds"] = (
            time.perf_counter()
            - step_start_counter
        )

        step_result["error_message"] = str(error)

        try:

            persist_step(step_result)

        except Exception:

            logger.exception(
                "Unable to persist failed step audit"
            )

        logger.exception(
            "STEP %02d FAILED | %s",
            step_number,
            step_name
        )

        raise


# ======================================================
# COMMON METHOD: MARK PIPELINE AS SKIPPED
# ======================================================

def mark_pipeline_skipped(
    reason,
    message
):

    skip_message = f"{reason}: {message}"

    pipeline_result["status"] = "SKIPPED"

    pipeline_result["skip_reason"] = skip_message

    pipeline_result["error_message"] = skip_message

    pipeline_result["records_loaded"] = 0

    logger.warning(
        "Pipeline skipped: %s",
        skip_message
    )

    return skip_message


# ======================================================
# COMMON METHOD: MARK STEP AS SKIPPED
# ======================================================

def mark_step_skipped(
    step,
    message
):

    step["status"] = "SKIPPED"

    step["error_message"] = message

    logger.warning(
        "Step skipped: %s | Reason: %s",
        step["step_name"],
        message
    )


# ======================================================
# COMMON METHOD: AUDIT SKIPPED SOURCE FILES
# ======================================================

def audit_skipped_files(message):

    if not audit_ready:

        logger.warning(
            "Audit disabled. Skip reason is available "
            "in execution logs only."
        )

        return

    for file_metadata in source_files:

        log_file_processing(
            spark=spark,
            runtime_config=runtime_config,
            run_id=run_id,
            file_metadata=file_metadata,
            status="SKIPPED",
            records_loaded=0,
            processing_start_time=processing_start_time,
            processing_end_time=utc_now(),
            error_message=message
        )

        logger.info(
            "Skipped file audited: %s",
            file_metadata["file_path"]
        )


# ======================================================
# START PIPELINE EXECUTION
# ======================================================

print("=" * 100)

print("DATAHUB BRONZE INGESTION PIPELINE")

print("=" * 100)

print("Run ID       :", run_id)

print("Project Root :", PROJECT_ROOT)

print("Start Time   :", pipeline_start_time.isoformat())

print("=" * 100)


try:

    # ==================================================
    # PIPELINE STEP 01: INITIALIZE FRAMEWORK
    # ==================================================

    with execute_step(
        "Initialize Framework"
    ):

        initialize_project()

        logger.info(
            "Project root: %s",
            PROJECT_ROOT
        )

        logger.info(
            "Configuration directory: %s",
            CONFIG_DIRECTORY
        )

        logger.info(
            "Framework initialization successful"
        )


    # ==================================================
    # PIPELINE STEP 02: READ NOTEBOOK PARAMETERS
    # ==================================================

    with execute_step(
        "Read Notebook Parameters"
    ):

        dbutils.widgets.text(
            "environment_config",
            "environment.yaml"
        )

        dbutils.widgets.text(
            "pipeline_config",
            "customer_ingestion.yaml"
        )

        environment_config_value = (
            dbutils.widgets.get(
                "environment_config"
            )
        )

        pipeline_config_value = (
            dbutils.widgets.get(
                "pipeline_config"
            )
        )

        registered_config_root = (
            get_registered_config_root()
        )

        environment_path = resolve_config_path(
            environment_config_value,
            registered_config_root
        )

        pipeline_path = resolve_config_path(
            pipeline_config_value,
            registered_config_root
        )

        configuration_source = validate_config_pair(
            environment_path,
            pipeline_path,
            registered_config_root
        )

        pipeline_result[
            "environment_config_path"
        ] = str(environment_path)

        pipeline_result[
            "pipeline_config_path"
        ] = str(pipeline_path)

        pipeline_result[
            "configuration_source"
        ] = configuration_source

        logger.info(
            "Environment configuration: %s",
            environment_path
        )

        logger.info(
            "Pipeline configuration: %s",
            pipeline_path
        )

        logger.info(
            "Configuration source: %s",
            configuration_source
        )


    # ==================================================
    # PIPELINE STEP 03: LOAD AND VALIDATE CONFIGURATION
    # ==================================================

    with execute_step(
        "Load and Validate Configuration"
    ):

        runtime_config = load_config(
            environment_path=environment_path,
            pipeline_path=pipeline_path
        )

        environment_config = runtime_config[
            "environment"
        ]

        pipeline_config = runtime_config[
            "pipeline"
        ]

        resources = runtime_config[
            "resources"
        ]

        validate_job_config(
            pipeline_config
        )

        pipeline_name = pipeline_config[
            "pipeline"
        ][
            "name"
        ]

        bronze_table = resources[
            "bronze_table"
        ]

        pipeline_result[
            "pipeline_name"
        ] = pipeline_name

        pipeline_result[
            "bronze_table"
        ] = bronze_table

        actual_config_hash = generate_config_hash(
            environment_config,
            pipeline_config
        )

        pipeline_result[
            "config_hash"
        ] = actual_config_hash

        # ----------------------------------------------
        # VALIDATE REGISTERED CONFIGURATION INTEGRITY
        # ----------------------------------------------

        if configuration_source == "REGISTERED":

            expected_config_hash = (
                pipeline_path.parent.name
            )

            registered_pipeline_name = (
                pipeline_path.parent.parent.name
            )

            if registered_pipeline_name != pipeline_name:

                raise ValueError(
                    "Registered pipeline directory does "
                    "not match configured pipeline name"
                )

            if actual_config_hash != expected_config_hash:

                raise ValueError(
                    "Registered configuration hash mismatch. "
                    "Configuration may have been modified."
                )

        logger.info(
            "Pipeline name: %s",
            pipeline_name
        )

        logger.info(
            "Bronze target table: %s",
            bronze_table
        )

        logger.info(
            "Source directory: %s",
            resources["source_directory"]
        )

        logger.info(
            "Configuration hash: %s",
            actual_config_hash
        )

        logger.info(
            "Source format: %s",
            pipeline_config["source"]["format"]
        )

        logger.info(
            "Automatic schema detection: %s",
            pipeline_config.get(
                "schema",
                {}
            ).get(
                "auto_detect",
                False
            )
        )


    # ==================================================
    # PIPELINE STEP 04: INITIALIZE AUDIT TABLES
    # ==================================================

    with execute_step(
        "Initialize Audit Tables"
    ) as step:

        if is_audit_enabled(runtime_config):

            initialize_audit_tables(
                spark=spark,
                runtime_config=runtime_config
            )

            log_pipeline_start(
                spark=spark,
                runtime_config=runtime_config,
                run_id=run_id,
                start_time=pipeline_start_time
            )

            audit_ready = True

            # Persist steps executed before
            # audit initialization.

            for previous_step in step_results:

                persist_step(previous_step)

            logger.info(
                "Execution audit initialized"
            )

        else:

            step["status"] = "SKIPPED"

            logger.info(
                "Audit logging disabled"
            )


    # ==================================================
    # PIPELINE STEP 05: INITIALIZE WATERMARK CONTROL
    # ==================================================

    with execute_step(
        "Initialize Watermark Control"
    ) as step:

        if pipeline_config["source"].get("type", "file") == "kafka":

            step["status"] = "SKIPPED"

        elif pipeline_config["checkpoint"]["enabled"]:

            initialize_watermark_table(
                spark=spark,
                runtime_config=runtime_config
            )

            register_pipeline_watermark(
                spark=spark,
                runtime_config=runtime_config
            )

            logger.info(
                "Watermark control initialized"
            )

        else:

            step["status"] = "SKIPPED"

            logger.info(
                "Checkpoint disabled"
            )


    # ==================================================
    # PIPELINE STEP 06: VALIDATE EXECUTION STATUS
    # ==================================================

    with execute_step(
        "Validate Pipeline Execution Status"
    ) as step:

        skip_reason = None

        # ----------------------------------------------
        # CHECK PIPELINE ENABLED FLAG
        # ----------------------------------------------

        if not pipeline_config["pipeline"]["enabled"]:

            skip_reason = (
                "Pipeline disabled in configuration"
            )

        # ----------------------------------------------
        # CHECK JOB ENABLED FLAG
        # ----------------------------------------------

        elif not pipeline_config.get(
            "job",
            {}
        ).get(
            "enabled",
            True
        ):

            skip_reason = (
                "Job disabled in configuration"
            )

        # ----------------------------------------------
        # CHECK BRONZE ENABLED FLAG
        # ----------------------------------------------

        elif not pipeline_config["bronze"]["enabled"]:

            skip_reason = (
                "Bronze ingestion disabled"
            )

        # ----------------------------------------------
        # VALIDATE REGISTERED PIPELINE
        # ----------------------------------------------

        elif configuration_source == "REGISTERED":

            registered_pipeline = (
                get_registered_pipeline(
                    spark=spark,
                    environment_config=environment_config,
                    pipeline_name=pipeline_name
                )
            )

            if registered_pipeline is None:

                raise RuntimeError(
                    f"Pipeline not found in registry: "
                    f"{pipeline_name}"
                )

            registration_status = (
                registered_pipeline[
                    "registration_status"
                ]
            )

            pipeline_result["job_id"] = (
                registered_pipeline["job_id"]
            )

            pipeline_result["config_version"] = (
                registered_pipeline["config_version"]
            )

            if (
                not registered_pipeline["enabled"]
                or registration_status in {
                    "DISABLED",
                    "CONFIG_MISSING"
                }
            ):

                skip_reason = (
                    "Pipeline disabled in registry. "
                    f"Registration status: "
                    f"{registration_status}"
                )

            elif registration_status not in {
                "REGISTERED",
                "FAILED"
            }:

                raise RuntimeError(
                    "Invalid pipeline registration status: "
                    f"{registration_status}"
                )

            elif registered_pipeline[
                "config_hash"
            ] != actual_config_hash:

                raise RuntimeError(
                    "Pipeline configuration version "
                    "does not match active registry version"
                )

            else:

                logger.info(
                    "Registered Job ID: %s",
                    registered_pipeline["job_id"]
                )

                logger.info(
                    "Registered configuration version: %s",
                    registered_pipeline["config_version"]
                )

        else:

            logger.info(
                "Manual Workspace execution. "
                "Registry validation not required."
            )

        if skip_reason:

            pipeline_execution_enabled = False

            skip_message = mark_pipeline_skipped(
                reason="PIPELINE_DISABLED",
                message=skip_reason
            )

            mark_step_skipped(
                step,
                skip_message
            )


    # ==================================================
    # CONTINUE ONLY IF PIPELINE IS ENABLED
    # ==================================================

    source_config = pipeline_config["source"]
    source_type = source_config.get("type", "file")
    execution_mode = source_config.get("execution_mode", "batch")

    # Kafka streaming uses Spark checkpoints, not the batch offset table.
    if pipeline_execution_enabled and source_type == "kafka" and execution_mode == "streaming":
        from framework.reader_factory import read_kafka_streaming
        from framework.schema_manager import validate_streaming_schema
        from framework.bronze_loader import load_bronze_stream
        from framework.checkpoint_manager import resolve_streaming_checkpoint
        from framework.audit_manager import initialize_streaming_audit_table, log_streaming_progress, log_streaming_window
        from framework.kafka_connector import test_kafka_connection

        with execute_step("Resolve Streaming Checkpoint"):
            pipeline_result["streaming_checkpoint_path"] = resolve_streaming_checkpoint(runtime_config)

        with execute_step("Initialize Streaming Audit"):
            initialize_streaming_audit_table(spark, runtime_config)

        with execute_step("Test Kafka Connectivity") as step:
            if source_config.get("connectivity_test", {}).get("enabled", False):
                test_kafka_connection(runtime_config, dbutils)
            else:
                step["status"] = "SKIPPED"

        with execute_step("Read Kafka Stream"):
            raw_df = read_kafka_streaming(spark, runtime_config, dbutils, run_id)

        with execute_step("Validate Streaming Schema"):
            bronze_df = validate_streaming_schema(spark, raw_df, runtime_config)

        query = None
        seen_batches = set()
        pipeline_result["records_loaded"] = 0
        trigger_type = pipeline_config["streaming"]["trigger"]["type"]
        audit_enabled = pipeline_config["audit"]["enabled"]
        idle_interval = 60
        idle_start = None
        idle_counter = None
        stream_start = datetime.now(timezone.utc)

        def capture_streaming_progress():
            # Include lastProgress as well as the bounded recentProgress buffer.
            events = list(query.recentProgress or [])
            latest = query.lastProgress
            if latest:
                events.append(latest)
            valid_events = [event for event in events
                            if event and event.get("batchId") is not None
                            and event.get("numInputRows") is not None]
            if len(valid_events) != len(events):
                logger.warning("Skipping incomplete Spark progress events")
            for progress in sorted(valid_events, key=lambda item: int(item["batchId"])):
                batch_id = int(progress["batchId"])
                rows = int(progress["numInputRows"])
                if batch_id in seen_batches or rows <= 0:
                    continue
                log_streaming_progress(spark, runtime_config, run_id, progress)
                pipeline_result["records_loaded"] += rows
                seen_batches.add(batch_id)
            return latest

        try:
            with execute_step("Start Bronze Streaming Query"):
                bronze_write_attempted = True
                query = load_bronze_stream(spark, bronze_df, runtime_config)
                pipeline_result["streaming_query_id"] = str(query.id)
                pipeline_result["status"] = "RUNNING"

            with execute_step("Monitor Streaming Query"):
                while not query.awaitTermination(2):
                    before = pipeline_result["records_loaded"]
                    latest = capture_streaming_progress()
                    if trigger_type == "processing_time" and audit_enabled:
                        status = query.status
                        # Only count observed idle time; never classify an active trigger as idle.
                        idle = (query.isActive and status.get("isDataAvailable") is False
                                and status.get("isTriggerActive") is False
                                and "waiting for data" in status.get("message", "").lower()
                                and before == pipeline_result["records_loaded"])
                        now = datetime.now(timezone.utc)
                        if not idle:
                            idle_start = idle_counter = None
                        elif idle_start is None:
                            idle_start, idle_counter = now, time.monotonic()
                        elif time.monotonic() - idle_counter >= idle_interval:
                            offsets = None
                            sources = (latest or {}).get("sources", [])
                            if len(sources) == 1:
                                offsets = sources[0].get("endOffset")
                            log_streaming_window(
                                spark, runtime_config, run_id, query.id,
                                idle_start, now, 0, "NO_DATA",
                                f"idle:{idle_start.isoformat()}",
                                "Query observed waiting for data; no new records in monitoring window",
                                offsets=offsets
                            )
                            idle_start, idle_counter = now, time.monotonic()
                capture_streaming_progress()
                if trigger_type == "processing_time":
                    raise RuntimeError("Continuous streaming query terminated unexpectedly")
                bronze_write_completed = True

            with execute_step("Verify Kafka Streaming Bronze Records"):
                # Reconcile against committed Bronze rows for this execution.
                committed = (
                    spark.table(bronze_table).filter(F.col("_run_id") == run_id).count()
                    if spark.catalog.tableExists(bronze_table) else 0
                )
                pipeline_result["records_loaded"] = committed
                if audit_enabled:
                    audit_table = runtime_config["resources"]["streaming_progress_table"]
                    audited = (spark.table(audit_table)
                               .filter((F.col("run_id") == run_id) & (F.col("status") == "SUCCESS"))
                               .agg(F.sum("records_processed").alias("total")).first()["total"] or 0)
                    if committed == 0:
                        log_streaming_window(
                            spark, runtime_config, run_id, query.id,
                            stream_start, datetime.now(timezone.utc), 0, "NO_DATA",
                            "no_data", "AvailableNow completed without loading new Kafka records"
                        )
                    elif committed > audited:
                        log_streaming_window(
                            spark, runtime_config, run_id, query.id,
                            stream_start, datetime.now(timezone.utc), committed - audited,
                            "SUCCESS", "reconciled",
                            "Committed Bronze records not represented in captured Spark progress"
                        )
                    elif audited > committed:
                        logger.warning("Streaming audit count exceeds committed Bronze count: %s > %s", audited, committed)
            pipeline_result["status"] = "SUCCESS" if committed else "NO_DATA"
        finally:
            if query is not None and query.isActive:
                query.stop()

    elif pipeline_execution_enabled and source_type == "kafka" and execution_mode == "batch":

        from framework.kafka_connector import (
            test_kafka_connection,
            resolve_batch_offsets
        )

        with execute_step("Initialize Kafka Checkpoint"):
            initialize_kafka_offset_table(spark, runtime_config)

        with execute_step("Test Kafka Connectivity") as step:
            if pipeline_config["source"].get("connectivity_test", {}).get("enabled", False):
                test_kafka_connection(runtime_config, dbutils)
            else:
                step["status"] = "SKIPPED"

        with execute_step("Resolve Kafka Batch Offsets"):
            checkpoint_offsets = get_kafka_offsets(spark, runtime_config)
            batch_offsets = resolve_batch_offsets(
                runtime_config, dbutils, checkpoint_offsets
            )
            pipeline_result["kafka_batch_offsets"] = batch_offsets

        with execute_step("Read Kafka Messages"):
            raw_df = read_kafka(
                spark=spark,
                runtime_config=runtime_config,
                dbutils=dbutils,
                batch_offsets=batch_offsets,
                run_id=run_id,
                ingestion_ts=pipeline_start_time
            )

        if raw_df is None:
            pipeline_result["status"] = "NO_DATA"
            pipeline_result["records_loaded"] = 0
        else:
            with execute_step("Validate Kafka Schema"):
                # Prevent positional remapping of Kafka envelope columns.
                if spark.catalog.tableExists(bronze_table):
                    actual = {f.name: f.dataType for f in raw_df.schema.fields}
                    expected = {f.name: f.dataType for f in spark.table(bronze_table).schema.fields}
                    if actual != expected:
                        raise ValueError("Kafka Bronze envelope schema mismatch")
                schema_validation = validate_raw_schema(
                    spark=spark, df=raw_df, runtime_config=runtime_config
                )
                pipeline_result["schema_validation"] = schema_validation
                if schema_validation["action"] == "SKIP":
                    raise RuntimeError(schema_validation["message"])
                bronze_df = prepare_bronze_dataframe(
                    spark=spark, df=raw_df, runtime_config=runtime_config,
                    schema_result=schema_validation
                )
                if bronze_df is None:
                    raise RuntimeError("Missing Kafka Bronze DataFrame")
                if {f.name: f.dataType for f in bronze_df.schema.fields} != {f.name: f.dataType for f in raw_df.schema.fields}:
                    raise RuntimeError("Kafka envelope changed during schema preparation")

            with execute_step("Load Kafka Bronze"):
                bronze_write_attempted = True
                bronze_result = load_bronze(
                    spark=spark, df=bronze_df, runtime_config=runtime_config,
                    schema_result=schema_validation
                )
                pipeline_result["bronze_result"] = bronze_result
                if bronze_result["status"] != "SUCCESS":
                    raise RuntimeError(f"Kafka Bronze write unsuccessful: {bronze_result}")
                bronze_write_completed = True

            with execute_step("Verify Kafka Bronze Records"):
                pipeline_result["records_loaded"] = (
                    spark.table(bronze_table)
                    .filter(F.col("_run_id") == run_id)
                    .count()
                )

            with execute_step("Update Kafka Offsets"):
                update_kafka_offsets(
                    spark=spark, runtime_config=runtime_config,
                    run_id=run_id, ending_offsets=batch_offsets["ending_offsets"]
                )

            pipeline_result["status"] = "SUCCESS"

    elif pipeline_execution_enabled:

        # ==============================================
        # PIPELINE STEP 07: DISCOVER SOURCE FILES
        # ==============================================

        with execute_step(
            "Discover Source Files"
        ) as step:

            source_files = list_source_files(
                runtime_config
            )

            processing_start_time = utc_now()

            pipeline_result[
                "files_discovered"
            ] = len(source_files)

            pipeline_result[
                "source_size_bytes"
            ] = sum(
                file_metadata["file_size"]
                for file_metadata in source_files
            )

            logger.info(
                "Total source files discovered: %s",
                len(source_files)
            )

            logger.info(
                "Total source size in bytes: %s",
                pipeline_result["source_size_bytes"]
            )

            for file_metadata in source_files[:20]:

                logger.info(
                    "Source file: %s | Size: %s bytes",
                    file_metadata["file_path"],
                    file_metadata["file_size"]
                )

            if len(source_files) > 20:

                logger.info(
                    "Additional source files: %s",
                    len(source_files) - 20
                )

            if audit_ready:

                for file_metadata in source_files:

                    log_file_processing(
                        spark=spark,
                        runtime_config=runtime_config,
                        run_id=run_id,
                        file_metadata=file_metadata,
                        status="DISCOVERED",
                        processing_start_time=(
                            processing_start_time
                        )
                    )

            if not source_files:

                pipeline_result["status"] = "NO_DATA"

                pipeline_result["records_loaded"] = 0

                step["status"] = "NO_DATA"

                logger.warning(
                    "No matching source files discovered"
                )


        # ==============================================
        # CONTINUE ONLY IF SOURCE FILES EXIST
        # ==============================================

        if source_files:

            # ==========================================
            # PIPELINE STEP 08: READ SOURCE DATA
            # ==========================================

            with execute_step(
                "Read Source Data"
            ):

                raw_df = read_files(
                    spark=spark,
                    source_files=source_files,
                    runtime_config=runtime_config,
                    run_id=run_id
                )

                logger.info(
                    "Source columns: %s",
                    raw_df.columns
                )

                logger.info(
                    "Source schema: %s",
                    raw_df.schema.simpleString()
                )


            # ==========================================
            # PIPELINE STEP 09: VALIDATE TARGET SCHEMA
            # ==========================================

            with execute_step(
                "Validate Target Schema"
            ) as step:

                schema_validation = validate_raw_schema(
                    spark=spark,
                    df=raw_df,
                    runtime_config=runtime_config
                )

                pipeline_result[
                    "schema_validation"
                ] = schema_validation

                logger.info(
                    "Schema validation status: %s",
                    schema_validation["status"]
                )

                logger.info(
                    "Schema action: %s",
                    schema_validation["action"]
                )

                logger.info(
                    "Schema reason: %s",
                    schema_validation["reason"]
                )

                logger.info(
                    "Schema message: %s",
                    schema_validation["message"]
                )

                logger.info(
                    "Target table exists: %s",
                    schema_validation["table_exists"]
                )

                logger.info(
                    "Source business column count: %s",
                    schema_validation[
                        "source_column_count"
                    ]
                )

                logger.info(
                    "Target business column count: %s",
                    schema_validation[
                        "target_column_count"
                    ]
                )

                logger.info(
                    "Mapped column count: %s",
                    schema_validation[
                        "mapping_column_count"
                    ]
                )

                # --------------------------------------
                # HANDLE SCHEMA VALIDATION SKIP
                # --------------------------------------

                if schema_validation["action"] == "SKIP":

                    skip_message = mark_pipeline_skipped(
                        reason=schema_validation["reason"],
                        message=schema_validation["message"]
                    )

                    mark_step_skipped(
                        step,
                        skip_message
                    )

                # --------------------------------------
                # PREPARE BRONZE DATAFRAME
                # --------------------------------------

                else:

                    bronze_df = prepare_bronze_dataframe(
                        spark=spark,
                        df=raw_df,
                        runtime_config=runtime_config,
                        schema_result=schema_validation
                    )

                    if bronze_df is None:

                        raise RuntimeError(
                            "Prepared Bronze DataFrame "
                            "is missing"
                        )

                    logger.info(
                        "Prepared Bronze schema: %s",
                        bronze_df.schema.simpleString()
                    )


            # ==========================================
            # PIPELINE STEP 10: LOAD BRONZE DELTA TABLE
            # ==========================================

            with execute_step(
                "Load Bronze Delta Table"
            ) as step:

                if schema_validation["action"] == "SKIP":

                    mark_step_skipped(
                        step,
                        pipeline_result["skip_reason"]
                    )

                else:

                    bronze_write_attempted = True

                    bronze_result = load_bronze(
                        spark=spark,
                        df=bronze_df,
                        runtime_config=runtime_config,
                        schema_result=schema_validation
                    )

                    pipeline_result[
                        "bronze_result"
                    ] = bronze_result

                    if bronze_result["status"] == "SKIPPED":

                        bronze_write_attempted = False

                        skip_message = mark_pipeline_skipped(
                            reason=bronze_result["reason"],
                            message=bronze_result["message"]
                        )

                        mark_step_skipped(
                            step,
                            skip_message
                        )

                    elif bronze_result["status"] != "SUCCESS":

                        raise RuntimeError(
                            "Bronze loading did not complete "
                            f"successfully: {bronze_result}"
                        )

                    else:

                        bronze_write_completed = True

                        logger.info(
                            "Bronze target: %s",
                            bronze_result["table_name"]
                        )

                        logger.info(
                            "Bronze action: %s",
                            bronze_result["action"]
                        )

                        logger.info(
                            "Bronze write mode: %s",
                            bronze_result["write_mode"]
                        )

                        logger.info(
                            "Bronze message: %s",
                            bronze_result["message"]
                        )


            # ==========================================
            # PIPELINE STEP 11: VERIFY BRONZE RECORDS
            # ==========================================

            with execute_step(
                "Verify Bronze Records"
            ) as step:

                if pipeline_result["status"] == "SKIPPED":

                    mark_step_skipped(
                        step,
                        pipeline_result["skip_reason"]
                    )

                else:

                    metadata_enabled = pipeline_config[
                        "bronze"
                    ].get(
                        "metadata",
                        {}
                    ).get(
                        "enabled",
                        False
                    )

                    if metadata_enabled:

                        bronze_run_df = (
                            spark.table(bronze_table)
                            .filter(
                                F.col("_run_id") == run_id
                            )
                        )

                        file_count_df = (
                            bronze_run_df
                            .groupBy("_source_file")
                            .agg(
                                F.count("*").alias(
                                    "records_loaded"
                                )
                            )
                        )

                        # Collect aggregated counts only.

                        file_count_rows = (
                            file_count_df.collect()
                        )

                        file_record_counts = {

                            row["_source_file"]: (
                                row["records_loaded"]
                            )

                            for row in file_count_rows
                        }

                        expected_file_paths = {

                            file_metadata["file_path"]

                            for file_metadata in source_files
                        }

                        unexpected_file_paths = (
                            set(file_record_counts)
                            - expected_file_paths
                        )

                        if unexpected_file_paths:

                            raise RuntimeError(
                                "Unexpected source files "
                                "found in Bronze data: "
                                f"{unexpected_file_paths}"
                            )

                        total_records_loaded = sum(
                            file_record_counts.values()
                        )

                        pipeline_result[
                            "records_loaded"
                        ] = total_records_loaded

                        records_verified = True

                        logger.info(
                            "Total Bronze records loaded: %s",
                            total_records_loaded
                        )

                        for file_metadata in source_files:

                            file_path = file_metadata[
                                "file_path"
                            ]

                            logger.info(
                                "File: %s | Records: %s",
                                file_path,
                                file_record_counts.get(
                                    file_path,
                                    0
                                )
                            )

                    else:

                        step["status"] = "SKIPPED"

                        pipeline_result[
                            "records_loaded"
                        ] = None

                        logger.warning(
                            "Bronze metadata disabled. "
                            "Run-level record verification "
                            "skipped."
                        )


            # ==========================================
            # PIPELINE STEP 12: FINALIZE FILE AUDIT
            # ==========================================

            with execute_step(
                "Finalize File Processing Audit"
            ) as step:

                # --------------------------------------
                # AUDIT FILES SKIPPED BY SCHEMA MANAGER
                # --------------------------------------

                if pipeline_result["status"] == "SKIPPED":

                    if audit_ready:

                        audit_skipped_files(
                            pipeline_result["skip_reason"]
                        )

                        logger.info(
                            "Skipped file audit completed"
                        )

                    else:

                        step["status"] = "SKIPPED"

                        logger.warning(
                            "File processing audit disabled"
                        )

                # --------------------------------------
                # AUDIT SUCCESSFULLY LOADED FILES
                # --------------------------------------

                elif audit_ready:

                    for file_metadata in source_files:

                        file_path = file_metadata[
                            "file_path"
                        ]

                        records_loaded = (

                            file_record_counts.get(
                                file_path,
                                0
                            )

                            if records_verified

                            else None
                        )

                        log_file_processing(
                            spark=spark,
                            runtime_config=runtime_config,
                            run_id=run_id,
                            file_metadata=file_metadata,
                            status="BRONZE_LOADED",
                            records_loaded=records_loaded,
                            processing_start_time=(
                                processing_start_time
                            ),
                            processing_end_time=utc_now()
                        )

                    logger.info(
                        "File processing audit completed"
                    )

                else:

                    step["status"] = "SKIPPED"

                    logger.info(
                        "File processing audit disabled"
                    )


            # ==========================================
            # SET FINAL SUCCESS STATUS
            # ==========================================

            if pipeline_result["status"] != "SKIPPED":

                if not bronze_write_completed:

                    raise RuntimeError(
                        "Pipeline completed without "
                        "a successful Bronze write"
                    )

                pipeline_result["status"] = "SUCCESS"


# ======================================================
# HANDLE PIPELINE FAILURE
# ======================================================

except Exception as error:

    pipeline_result["status"] = "FAILED"

    pipeline_result["failed_step"] = (
        failed_step
        or "Pipeline Execution"
    )

    pipeline_result["error_message"] = str(error)

    logger.exception(
        "Pipeline execution failed"
    )

    # --------------------------------------------------
    # UPDATE FILE PROCESSING AUDIT
    # --------------------------------------------------

    if audit_ready:

        for file_metadata in source_files:

            try:

                file_path = file_metadata[
                    "file_path"
                ]

                if bronze_write_completed:

                    file_status = "BRONZE_LOADED"

                elif bronze_write_attempted:

                    file_status = "WRITE_STATUS_UNKNOWN"

                else:

                    file_status = "NOT_LOADED"

                if records_verified:

                    records_loaded = (
                        file_record_counts.get(
                            file_path,
                            0
                        )
                    )

                elif not bronze_write_attempted:

                    records_loaded = 0

                else:

                    records_loaded = None

                log_file_processing(
                    spark=spark,
                    runtime_config=runtime_config,
                    run_id=run_id,
                    file_metadata=file_metadata,
                    status=file_status,
                    records_loaded=records_loaded,
                    processing_start_time=(
                        processing_start_time
                    ),
                    processing_end_time=utc_now(),
                    error_message=str(error)
                )

            except Exception:

                logger.exception(
                    "Failed to update file audit: %s",
                    file_metadata["file_path"]
                )

    raise


# ======================================================
# FINALIZE PIPELINE EXECUTION
# ======================================================

finally:

    pipeline_result["end_time"] = utc_now()

    pipeline_result["duration_seconds"] = (
        time.perf_counter()
        - pipeline_start_counter
    )

    pipeline_result[
        "bronze_write_completed"
    ] = bronze_write_completed

    pipeline_result[
        "steps"
    ] = step_results

    # --------------------------------------------------
    # UPDATE PIPELINE EXECUTION AUDIT
    # --------------------------------------------------

    if audit_ready:

        try:

            log_pipeline_end(
                spark=spark,
                runtime_config=runtime_config,
                pipeline_result=pipeline_result
            )

        except Exception as audit_error:

            pipeline_result[
                "audit_finalization_error"
            ] = str(audit_error)

            logger.exception(
                "Unable to finalize pipeline execution audit"
            )

            if pipeline_result["status"] != "FAILED":

                pipeline_result["status"] = "FAILED"

                pipeline_result["failed_step"] = (
                    "Finalize Pipeline Audit"
                )

                pipeline_result["error_message"] = (
                    str(audit_error)
                )

                finalization_error = audit_error


    # ==================================================
    # PRINT PIPELINE STEP SUMMARY
    # ==================================================

    print()

    print("=" * 110)

    print("PIPELINE STEP EXECUTION SUMMARY")

    print("=" * 110)

    print(
        f"{'STEP':<8}"
        f"{'STEP NAME':<48}"
        f"{'STATUS':<18}"
        f"{'DURATION (SEC)':<20}"
    )

    print("-" * 110)

    for step_result in step_results:

        step_duration = (
            step_result.get(
                "duration_seconds"
            )
            or 0
        )

        print(
            f"{step_result['step_number']:<8}"
            f"{step_result['step_name']:<48}"
            f"{step_result['status']:<18}"
            f"{step_duration:<20.2f}"
        )

        if step_result.get("error_message"):

            print(
                "Message: "
                f"{step_result['error_message']}"
            )

    print("=" * 110)


    # ==================================================
    # PRINT PIPELINE EXECUTION SUMMARY
    # ==================================================

    print()

    print("=" * 100)

    print("PIPELINE EXECUTION SUMMARY")

    print("=" * 100)

    summary_fields = [

        ("Run ID", "run_id"),

        ("Pipeline Name", "pipeline_name"),

        ("Configuration Source", "configuration_source"),

        ("Configuration Version", "config_version"),

        ("Configuration Hash", "config_hash"),

        ("Registered Job ID", "job_id"),

        ("Pipeline Status", "status"),

        ("Bronze Target", "bronze_table"),

        ("Files Discovered", "files_discovered"),

        ("Source Size Bytes", "source_size_bytes"),

        ("Records Loaded", "records_loaded"),

        ("Bronze Write Completed", "bronze_write_completed"),

        ("Start Time", "start_time"),

        ("End Time", "end_time"),

        ("Duration Seconds", "duration_seconds"),

        ("Failed Step", "failed_step"),

        ("Error Message", "error_message"),

        ("Skip Reason", "skip_reason")
    ]

    for label, key in summary_fields:

        print(
            f"{label:<25}: "
            f"{pipeline_result.get(key)}"
        )


    # ==================================================
    # PRINT SCHEMA VALIDATION SUMMARY
    # ==================================================

    if schema_validation is not None:

        print()

        print("=" * 100)

        print("SCHEMA VALIDATION SUMMARY")

        print("=" * 100)

        schema_summary_fields = [

            ("Schema Status", "status"),

            ("Schema Action", "action"),

            ("Schema Reason", "reason"),

            ("Target Table Exists", "table_exists"),

            ("Auto Detect", "auto_detect"),

            ("Source Column Count", "source_column_count"),

            ("Target Column Count", "target_column_count"),

            ("Mapping Column Count", "mapping_column_count"),

            ("Schema Message", "message")
        ]

        for label, key in schema_summary_fields:

            print(
                f"{label:<25}: "
                f"{schema_validation.get(key)}"
            )


    # ==================================================
    # PRINT DETAILED JSON RESULT
    # ==================================================

    print()

    print("=" * 100)

    print("DETAILED PIPELINE RESULT")

    print("=" * 100)

    print(
        json.dumps(
            pipeline_result,
            indent=4,
            default=str
        )
    )

    print("=" * 100)


# ======================================================
# FAIL JOB IF AUDIT FINALIZATION FAILED
# ======================================================

if finalization_error is not None:

    raise RuntimeError(
        "Pipeline execution audit finalization failed"
    ) from finalization_error


# ======================================================
# VALIDATE FINAL PIPELINE STATUS
# ======================================================

if pipeline_result["status"] not in {
    "SUCCESS",
    "SKIPPED",
    "NO_DATA"
}:

    raise RuntimeError(
        "Unexpected final pipeline status: "
        f"{pipeline_result['status']}"
    )


# ======================================================
# RETURN PIPELINE EXECUTION RESULT
# ======================================================

dbutils.notebook.exit(
    json.dumps(
        pipeline_result,
        default=str
    )
)