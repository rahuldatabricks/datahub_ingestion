"""
DataHub Ingestion Framework
Module: Reader Factory

Responsibilities:
    1. Validate supported file formats
    2. Retrieve reader options
    3. Read individual source files
    4. Read multiple source files
    5. Add ingestion metadata columns
    6. Return raw Spark DataFrames
    7. Read Kafka messages using bounded partition offsets
    8. Preserve Kafka message metadata and raw payload
"""

import logging

from datetime import datetime, timezone

from pyspark.sql import functions as F


logger = logging.getLogger(__name__)


# ======================================================
# SUPPORTED FILE FORMATS
# ======================================================

SUPPORTED_FORMATS = {
    "csv",
    "txt",
    "text",
    "orc",
    "avro",
    "parquet"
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
# VALIDATE FILE FORMAT
# ======================================================

def validate_file_format(file_format):

    if not isinstance(file_format, str):

        raise ValueError(
            "File format must be a string"
        )

    file_format = file_format.lower().strip()

    if file_format not in SUPPORTED_FORMATS:

        raise ValueError(
            f"Unsupported file format: {file_format}. "
            f"Supported formats: "
            f"{sorted(SUPPORTED_FORMATS)}"
        )

    return file_format


# ======================================================
# GET SOURCE CONFIGURATION
# ======================================================

def get_source_config(runtime_config):

    return runtime_config["pipeline"]["source"]


# ======================================================
# GET SCHEMA CONFIGURATION
# ======================================================

def get_schema_config(runtime_config):

    return runtime_config["pipeline"].get(
        "schema",
        {}
    )


# ======================================================
# CHECK AUTOMATIC SCHEMA DETECTION
# ======================================================

def is_auto_detect_enabled(runtime_config):

    schema_config = get_schema_config(
        runtime_config
    )

    return schema_config.get(
        "auto_detect",
        False
    )


# ======================================================
# CHECK TARGET TABLE EXISTENCE
# ======================================================

def target_table_exists(
    spark,
    runtime_config
):

    target_table = runtime_config[
        "resources"
    ][
        "bronze_table"
    ]

    exists = spark.catalog.tableExists(
        target_table
    )

    logger.info(
        "Target table: %s | Exists: %s",
        target_table,
        exists
    )

    return exists


# ======================================================
# GET READER OPTIONS
# ======================================================

def get_reader_options(
    runtime_config,
    target_exists=False
):

    source_config = get_source_config(
        runtime_config
    )

    file_format = validate_file_format(
        source_config["format"]
    )

    auto_detect = is_auto_detect_enabled(
        runtime_config
    )

    # Normalize option names to avoid duplicate
    # case-insensitive Spark reader options.

    options = {

        key.lower(): value

        for key, value in source_config.get(
            "options",
            {}
        ).items()
    }

    # ==================================================
    # CSV AND DELIMITED TXT OPTIONS
    # ==================================================

    if file_format == "csv":

        options.setdefault(
            "header",
            True
        )

        options.setdefault(
            "delimiter",
            ","
        )

        options.setdefault(
            "encoding",
            "UTF-8"
        )

        # Infer CSV data types only when:
        #
        # 1. Target table does not exist.
        # 2. Automatic schema detection is enabled.
        #
        # Otherwise, read CSV columns as strings.
        # Schema manager will perform conversion.

        infer_schema = (
            auto_detect
            and not target_exists
        )

        options["inferschema"] = infer_schema

        # Fail when malformed CSV records
        # are encountered during reading.

        options["mode"] = "FAILFAST"

        logger.info(
            "CSV header: %s",
            options["header"]
        )

        logger.info(
            "CSV delimiter: %s",
            options["delimiter"]
        )

        logger.info(
            "CSV inferSchema: %s",
            infer_schema
        )

    # ==================================================
    # PLAIN TEXT OPTIONS
    # ==================================================

    elif file_format in {"txt", "text"}:

        options.setdefault(
            "wholetext",
            False
        )

    # ==================================================
    # EMBEDDED SCHEMA FORMATS
    # ==================================================

    elif file_format in {
        "orc",
        "avro",
        "parquet"
    }:

        # These formats contain their own schema.
        #
        # Do not apply a manually defined schema
        # at the reader stage.

        unsupported_options = {

            "header",
            "delimiter",
            "sep",
            "inferschema"
        }

        invalid_options = (

            set(options.keys())

            & unsupported_options
        )

        if invalid_options:

            raise ValueError(
                f"Invalid reader options for "
                f"{file_format}: "
                f"{sorted(invalid_options)}"
            )

        # Do not merge different embedded schemas.

        if file_format in {
            "orc",
            "parquet"
        }:

            options["mergeschema"] = False

        # Prevent an explicit Avro reader schema
        # from replacing the embedded file schema.

        if (
            file_format == "avro"
            and "avroschema" in options
        ):

            raise ValueError(
                "avroSchema override is not supported. "
                "The embedded file schema must be used."
            )

        logger.info(
            "Using embedded schema for format: %s",
            file_format
        )

    return options


# ======================================================
# VALIDATE SOURCE COLUMN NAMES
# ======================================================

def validate_source_column_names(df):

    if not df.columns:

        raise ValueError(
            "Source file contains no columns"
        )

    seen_columns = set()

    for column_name in df.columns:

        normalized_name = column_name.lower()

        # Prevent source columns from conflicting
        # with framework metadata columns.

        if normalized_name in METADATA_COLUMNS:

            raise ValueError(
                f"Source contains reserved metadata "
                f"column: {column_name}"
            )

        # Prevent duplicate column names.

        if normalized_name in seen_columns:

            raise ValueError(
                f"Duplicate source column: "
                f"{column_name}"
            )

        seen_columns.add(
            normalized_name
        )

    return True


# ======================================================
# GET SOURCE BUSINESS COLUMNS
# ======================================================

def get_source_columns(df):

    return [

        column_name

        for column_name in df.columns

        if column_name not in METADATA_COLUMNS
    ]


# ======================================================
# GET SOURCE COLUMN COUNT
# ======================================================

def get_source_column_count(df):

    return len(
        get_source_columns(df)
    )


# ======================================================
# GET SOURCE SCHEMA
# ======================================================

def get_source_schema(df):

    return [

        {

            "name": field.name,

            "type": field.dataType.simpleString(),

            "nullable": field.nullable
        }

        for field in df.schema.fields

        if field.name not in METADATA_COLUMNS
    ]


# ======================================================
# ADD FRAMEWORK METADATA COLUMNS
# ======================================================

def add_metadata_columns(
    df,
    file_metadata,
    runtime_config,
    run_id,
    ingestion_ts=None
):

    pipeline_config = runtime_config[
        "pipeline"
    ]

    bronze_config = pipeline_config[
        "bronze"
    ]

    metadata_config = bronze_config.get(
        "metadata",
        {}
    )

    metadata_enabled = metadata_config.get(
        "enabled",
        False
    )

    if not metadata_enabled:

        logger.info(
            "Framework metadata columns disabled"
        )

        return df

    if not run_id:

        raise ValueError(
            "run_id is required when metadata "
            "columns are enabled"
        )

    pipeline_name = pipeline_config[
        "pipeline"
    ][
        "name"
    ]

    file_path = file_metadata[
        "file_path"
    ]

    if ingestion_ts is None:

        ingestion_ts = datetime.now(
            timezone.utc
        )

    df = (

        df

        .withColumn(
            "_run_id",
            F.lit(run_id).cast("string")
        )

        .withColumn(
            "_pipeline_name",
            F.lit(pipeline_name).cast("string")
        )

        .withColumn(
            "_source_file",
            F.lit(file_path).cast("string")
        )

        .withColumn(
            "_ingestion_ts",
            F.lit(ingestion_ts).cast("timestamp")
        )
    )

    logger.info(
        "Framework metadata columns added"
    )

    return df


# ======================================================
# CSV READER
# ======================================================

def read_csv(
    spark,
    file_path,
    options
):

    logger.info(
        "Reading CSV or delimited text file"
    )

    # Do not provide a YAML-defined schema here.
    #
    # We must first determine the actual number
    # of columns available in the source file.

    return (

        spark.read

        .format("csv")

        .options(**options)

        .load(file_path)
    )


# ======================================================
# PLAIN TEXT READER
# ======================================================

def read_text(
    spark,
    file_path,
    options
):

    logger.info(
        "Reading plain text file"
    )

    return (

        spark.read

        .format("text")

        .options(**options)

        .load(file_path)
    )


# ======================================================
# ORC READER
# ======================================================

def read_orc(
    spark,
    file_path,
    options
):

    logger.info(
        "Reading ORC file using embedded schema"
    )

    return (

        spark.read

        .format("orc")

        .options(**options)

        .load(file_path)
    )


# ======================================================
# AVRO READER
# ======================================================

def read_avro(
    spark,
    file_path,
    options
):

    logger.info(
        "Reading Avro file using embedded schema"
    )

    return (

        spark.read

        .format("avro")

        .options(**options)

        .load(file_path)
    )


# ======================================================
# PARQUET READER
# ======================================================

def read_parquet(
    spark,
    file_path,
    options
):

    logger.info(
        "Reading Parquet file using embedded schema"
    )

    return (

        spark.read

        .format("parquet")

        .options(**options)

        .load(file_path)
    )


# ======================================================
# READER REGISTRY
# ======================================================

READER_REGISTRY = {

    "csv": read_csv,

    "txt": read_text,

    "text": read_text,

    "orc": read_orc,

    "avro": read_avro,

    "parquet": read_parquet
}


# ======================================================
# READ SINGLE SOURCE FILE
# ======================================================

def read_file(
    spark,
    file_metadata,
    runtime_config,
    run_id,
    ingestion_ts=None,
    target_exists=None
):

    source_config = get_source_config(
        runtime_config
    )

    file_format = validate_file_format(
        source_config["format"]
    )

    file_path = file_metadata[
        "file_path"
    ]

    file_name = file_metadata[
        "file_name"
    ]

    if target_exists is None:

        target_exists = target_table_exists(
            spark,
            runtime_config
        )

    options = get_reader_options(

        runtime_config=runtime_config,

        target_exists=target_exists
    )

    logger.info(
        "========================================"
    )

    logger.info(
        "Reading source file: %s",
        file_name
    )

    logger.info(
        "Source file path: %s",
        file_path
    )

    logger.info(
        "Source file format: %s",
        file_format
    )

    # Get the appropriate reader function.

    reader_function = READER_REGISTRY[
        file_format
    ]

    # Read source data using its actual schema.

    df = reader_function(

        spark=spark,

        file_path=file_path,

        options=options
    )

    # Validate actual source columns.

    validate_source_column_names(df)

    source_schema = get_source_schema(df)

    logger.info(
        "Source column count: %s",
        len(source_schema)
    )

    # Log each detected column.

    for column in source_schema:

        logger.info(

            "Detected column: %s | "
            "Datatype: %s | "
            "Nullable: %s",

            column["name"],

            column["type"],

            column["nullable"]
        )

    # Add framework metadata after reading
    # and validating actual source columns.

    df = add_metadata_columns(

        df=df,

        file_metadata=file_metadata,

        runtime_config=runtime_config,

        run_id=run_id,

        ingestion_ts=ingestion_ts
    )

    logger.info(
        "Source DataFrame prepared: %s",
        file_name
    )

    return df


# ======================================================
# GET SCHEMA SIGNATURE
# ======================================================

def get_schema_signature(df):

    return [

        (

            field.name,

            field.dataType.json()
        )

        for field in df.schema.fields

        if field.name not in METADATA_COLUMNS
    ]


# ======================================================
# VALIDATE MULTIPLE FILE SCHEMAS
# ======================================================

def validate_file_schema_consistency(
    reference_schema,
    current_schema,
    file_path
):

    reference_count = len(
        reference_schema
    )

    current_count = len(
        current_schema
    )

    # Validate column count.

    if reference_count != current_count:

        raise ValueError(

            "SOURCE_FILE_COLUMN_COUNT_MISMATCH: "

            f"File: {file_path}. "

            f"Expected columns: {reference_count}. "

            f"Actual columns: {current_count}."
        )

    # Validate column names, order and datatypes.

    if reference_schema != current_schema:

        raise ValueError(

            "SOURCE_FILE_SCHEMA_MISMATCH: "

            f"File: {file_path}. "

            f"Expected schema: {reference_schema}. "

            f"Actual schema: {current_schema}."
        )

    return True


# ======================================================
# READ MULTIPLE SOURCE FILES
# ======================================================

def read_files(
    spark,
    source_files,
    runtime_config,
    run_id,
    ingestion_ts=None
):

    if not source_files:

        raise ValueError(
            "No source files provided for ingestion"
        )

    logger.info(
        "Total source files: %s",
        len(source_files)
    )

    # Use one ingestion timestamp for all files
    # belonging to the same pipeline execution.

    if ingestion_ts is None:

        ingestion_ts = datetime.now(
            timezone.utc
        )

    # Check target existence once per read operation.

    target_exists = target_table_exists(

        spark=spark,

        runtime_config=runtime_config
    )

    combined_df = None

    reference_schema = None

    files_read = 0

    for file_metadata in source_files:

        current_df = read_file(

            spark=spark,

            file_metadata=file_metadata,

            runtime_config=runtime_config,

            run_id=run_id,

            ingestion_ts=ingestion_ts,

            target_exists=target_exists
        )

        current_schema = get_schema_signature(
            current_df
        )

        # First file becomes the reference schema.

        if combined_df is None:

            combined_df = current_df

            reference_schema = current_schema

            logger.info(
                "Reference source schema established"
            )

        else:

            validate_file_schema_consistency(

                reference_schema=reference_schema,

                current_schema=current_schema,

                file_path=file_metadata["file_path"]
            )

            combined_df = combined_df.unionByName(

                current_df,

                allowMissingColumns=False
            )

        files_read += 1

        logger.info(
            "Source file prepared: %s of %s",
            files_read,
            len(source_files)
        )

    logger.info(
        "All source DataFrames prepared"
    )

    logger.info(
        "Total files prepared: %s",
        files_read
    )

    logger.info(
        "Final source business column count: %s",
        get_source_column_count(combined_df)
    )

    logger.info(
        "Final DataFrame column count "
        "including metadata: %s",
        len(combined_df.columns)
    )

    logger.info(
        "Final source schema: %s",
        combined_df.schema.simpleString()
    )

    return combined_df


# ======================================================
# READ KAFKA MESSAGES
# ======================================================

def read_kafka(
    spark,
    runtime_config,
    dbutils,
    batch_offsets,
    run_id,
    ingestion_ts=None
):

    from framework.kafka_connector import read_kafka_messages

    source = get_source_config(runtime_config)

    if source.get("type", "file") != "kafka":
        raise ValueError(
            "Kafka reader requires source.type=kafka"
        )

    logger.info(
        "Preparing Kafka source: %s",
        source["topic"]
    )

    kafka_df = read_kafka_messages(
        spark=spark,
        runtime_config=runtime_config,
        dbutils=dbutils,
        batch_offsets=batch_offsets
    )

    if kafka_df is None:
        logger.info(
            "No new Kafka messages available"
        )
        return None

    kafka_df = add_metadata_columns(
        df=kafka_df,
        file_metadata={
            "file_path": runtime_config["resources"]["source_path"]
        },
        runtime_config=runtime_config,
        run_id=run_id,
        ingestion_ts=ingestion_ts
    )

    logger.info(
        "Kafka source DataFrame prepared"
    )

    logger.info(
        "Final source schema: %s",
        kafka_df.schema.simpleString()
    )

    return kafka_df

# ======================================================
# READ KAFKA STREAMING MESSAGES
# ======================================================

def read_kafka_streaming(
    spark,
    runtime_config,
    dbutils,
    run_id
):
    from framework.kafka_connector import read_kafka_stream

    source = get_source_config(runtime_config)

    if source.get("type", "file") != "kafka":
        raise ValueError(
            "Kafka reader requires source.type=kafka"
        )

    if source.get("execution_mode") != "streaming":
        raise ValueError(
            "Kafka streaming execution mode is required"
        )

    logger.info(
        "Preparing Kafka streaming source: %s",
        source["topic"]
    )

    kafka_df = read_kafka_stream(
        spark=spark,
        runtime_config=runtime_config,
        dbutils=dbutils
    )

    if not kafka_df.isStreaming:
        raise RuntimeError(
            "Expected a streaming Kafka DataFrame"
        )

    kafka_df = add_metadata_columns(
        df=kafka_df,
        file_metadata={
            "file_path": runtime_config["resources"]["source_path"]
        },
        runtime_config=runtime_config,
        run_id=run_id
    )

    # Use micro-batch processing time instead of job start time.
    if runtime_config["pipeline"]["bronze"].get(
        "metadata", {}
    ).get("enabled", False):
        kafka_df = kafka_df.withColumn(
            "_ingestion_ts",
            F.current_timestamp()
        )

    logger.info(
        "Kafka streaming DataFrame prepared"
    )

    logger.info(
        "Final source schema: %s",
        kafka_df.schema.simpleString()
    )

    return kafka_df
