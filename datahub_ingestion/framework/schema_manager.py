
"""
DataHub Ingestion Framework
Module: Schema Manager

Responsibilities:
    1. Retrieve configured schema
    2. Map configuration data types to Spark data types
    3. Build target Spark schema
    4. Validate source columns
    5. Validate raw source data types
    6. Prepare typed data for future Silver processing

+--------------------------+---------------------------------------+
| Function                 | Responsibility                        |
+--------------------------+---------------------------------------+
| get_schema_config()      | Retrieve YAML schema configuration    |
| get_schema_columns()     | Retrieve configured column names      |
| get_spark_data_type()    | Convert YAML type to Spark type       |
| build_target_schema()    | Generate target StructType            |
| validate_source_columns()| Check missing and unexpected columns  |
| validate_raw_data_types()| Validate raw CSV string data types    |
| validate_raw_schema()    | Complete raw schema validation        |
| apply_target_schema()    | Prepare typed DataFrame for Silver    |
+--------------------------+---------------------------------------+
"""
import logging
import json
import re

from pyspark.sql import functions as F
from pyspark.sql import types as T


logger = logging.getLogger(__name__)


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

    schema_config = get_schema_config(runtime_config)

    return schema_config.get(
        "auto_detect",
        False
    )


# ======================================================
# GET CONFIGURED COLUMN MAPPING
# ======================================================

def get_column_mapping(runtime_config):

    schema_config = get_schema_config(runtime_config)

    return schema_config.get("columns") or []


# ======================================================
# GET CONFIGURED COLUMN NAMES
# ======================================================

def get_schema_columns(runtime_config):

    return [
        column["name"]
        for column in get_column_mapping(runtime_config)
    ]


# ======================================================
# GET TARGET BRONZE TABLE
# ======================================================

def get_target_table(runtime_config):

    return runtime_config["resources"]["bronze_table"]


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
# GET BUSINESS FIELDS
# ======================================================

def get_business_fields(df):

    return [
        field
        for field in df.schema.fields
        if field.name.lower() not in METADATA_COLUMNS
    ]


# ======================================================
# GET BUSINESS COLUMN NAMES
# ======================================================

def get_business_columns(df):

    return [
        field.name
        for field in get_business_fields(df)
    ]


# ======================================================
# GET BUSINESS COLUMN COUNT
# ======================================================

def get_business_column_count(df):

    return len(
        get_business_fields(df)
    )


# ======================================================
# GET METADATA FIELDS
# ======================================================

def get_metadata_fields(df):

    return [
        field
        for field in df.schema.fields
        if field.name.lower() in METADATA_COLUMNS
    ]


# ======================================================
# DETECT SOURCE SCHEMA
# ======================================================

def detect_source_schema(df):

    source_schema = T.StructType(
        get_business_fields(df)
    )

    logger.info(
        "Detected source schema: %s",
        source_schema.simpleString()
    )

    return source_schema


# ======================================================
# GET EXISTING TARGET TABLE SCHEMA
# ======================================================

def get_existing_target_schema(
    spark,
    table_name
):

    target_df = spark.table(table_name)

    target_schema = T.StructType(
        get_business_fields(target_df)
    )

    logger.info(
        "Existing target schema: %s",
        target_schema.simpleString()
    )

    return target_schema


# ======================================================
# CONVERT YAML DATATYPE TO SPARK DATATYPE
# ======================================================

def get_spark_data_type(data_type):

    data_type = str(data_type).strip().lower()

    supported_types = {
        "string": T.StringType,
        "integer": T.IntegerType,
        "int": T.IntegerType,
        "long": T.LongType,
        "bigint": T.LongType,
        "double": T.DoubleType,
        "boolean": T.BooleanType,
        "date": T.DateType,
        "timestamp": T.TimestampType
    }

    if data_type in supported_types:

        return supported_types[data_type]()

    # --------------------------------------------------
    # HANDLE DECIMAL DATATYPE
    # --------------------------------------------------

    decimal_match = re.fullmatch(
        r"decimal\((\d+),\s*(\d+)\)",
        data_type
    )

    if decimal_match:

        precision = int(decimal_match.group(1))

        scale = int(decimal_match.group(2))

        if not (
            1 <= precision <= 38
            and
            0 <= scale <= precision
        ):

            raise ValueError(
                "INVALID_DECIMAL_DATATYPE: "
                f"Precision: {precision}. "
                f"Scale: {scale}."
            )

        return T.DecimalType(
            precision,
            scale
        )

    raise ValueError(
        "UNSUPPORTED_DATATYPE: "
        f"{data_type}"
    )


# ======================================================
# BUILD TARGET SCHEMA FROM YAML COLUMN MAPPING
# ======================================================

def build_target_schema(runtime_config):

    column_mapping = get_column_mapping(
        runtime_config
    )

    schema_fields = []

    for column in column_mapping:

        column_name = column["name"]

        column_type = get_spark_data_type(
            column["type"]
        )

        nullable = column.get(
            "nullable",
            True
        )

        schema_fields.append(
            T.StructField(
                column_name,
                column_type,
                nullable
            )
        )

        logger.info(
            "Configured column: %s | "
            "Datatype: %s | "
            "Nullable: %s",
            column_name,
            column_type.simpleString(),
            nullable
        )

    target_schema = T.StructType(
        schema_fields
    )

    logger.info(
        "Configured target schema: %s",
        target_schema.simpleString()
    )

    return target_schema


# ======================================================
# BUILD AUTOMATIC SCHEMA FROM SOURCE DATAFRAME
# ======================================================

def build_auto_schema(df):

    return detect_source_schema(df)


# ======================================================
# BUILD SCHEMA VALIDATION RESULT
# ======================================================

def build_schema_result(
    action,
    reason,
    message,
    table_name,
    target_exists,
    auto_detect,
    source_count,
    target_count=None,
    mapping_count=None,
    source_columns=None,
    target_columns=None,
    mapped_columns=None
):

    status = (
        "SKIPPED"
        if action == "SKIP"
        else "SUCCESS"
    )

    result = {
        "status": status,
        "action": action,
        "reason": reason,
        "message": message,
        "table_name": table_name,
        "table_exists": target_exists,
        "auto_detect": auto_detect,
        "source_column_count": source_count,
        "target_column_count": target_count,
        "mapping_column_count": mapping_count,
        "source_columns": source_columns or [],
        "target_columns": target_columns or [],
        "mapped_columns": mapped_columns or []
    }

    logger.info(
        "========================================"
    )

    logger.info(
        "Schema validation result"
    )

    logger.info(
        "Target table: %s",
        table_name
    )

    logger.info(
        "Table exists: %s",
        target_exists
    )

    logger.info(
        "Auto detect: %s",
        auto_detect
    )

    logger.info(
        "Source column count: %s",
        source_count
    )

    logger.info(
        "Target column count: %s",
        target_count
    )

    logger.info(
        "Mapping column count: %s",
        mapping_count
    )

    logger.info(
        "Schema action: %s",
        action
    )

    logger.info(
        "Schema reason: %s",
        reason
    )

    logger.info(
        "Schema status: %s",
        status
    )

    if action == "SKIP":

        logger.warning(message)

    else:

        logger.info(message)

    logger.info(
        "========================================"
    )

    return result


# ======================================================
# DETERMINE SCHEMA MANAGEMENT ACTION
# ======================================================

def determine_schema_action(
    spark,
    df,
    runtime_config
):

    table_name = get_target_table(
        runtime_config
    )

    target_exists = table_exists(
        spark,
        table_name
    )

    auto_detect = is_auto_detect_enabled(
        runtime_config
    )

    source_columns = get_business_columns(df)

    source_count = len(source_columns)

    column_mapping = get_column_mapping(
        runtime_config
    )

    mapped_columns = [
        column["name"]
        for column in column_mapping
    ]

    mapping_count = len(mapped_columns)

    logger.info(
        "Starting schema management validation"
    )

    logger.info(
        "Source columns: %s",
        source_columns
    )

    logger.info(
        "Mapped columns: %s",
        mapped_columns
    )

    # ==================================================
    # CASE 2: TARGET TABLE ALREADY EXISTS
    # ==================================================
    #
    # Existing target schema takes precedence over
    # automatic detection and YAML column mapping.
    #
    # Metadata columns are excluded from column counts.
    # ==================================================

    if target_exists:

        target_schema = get_existing_target_schema(
            spark,
            table_name
        )

        target_columns = [
            field.name
            for field in target_schema.fields
        ]

        target_count = len(target_columns)

        # ==============================================
        # CASE 2.2: FILE AND TABLE COLUMN COUNTS DIFFER
        # ==============================================

        if source_count != target_count:

            return build_schema_result(
                action="SKIP",
                reason="TARGET_COLUMN_COUNT_MISMATCH",
                message=(
                    "Target table already exists. "
                    f"Source column count: {source_count}. "
                    f"Target column count: {target_count}. "
                    "Column counts do not match. "
                    "Data loading skipped."
                ),
                table_name=table_name,
                target_exists=True,
                auto_detect=auto_detect,
                source_count=source_count,
                target_count=target_count,
                mapping_count=mapping_count,
                source_columns=source_columns,
                target_columns=target_columns,
                mapped_columns=mapped_columns
            )

        # ==============================================
        # CASE 2.1: FILE AND TABLE COLUMN COUNTS MATCH
        # ==============================================

        return build_schema_result(
            action="LOAD_EXISTING",
            reason="EXISTING_SCHEMA_MATCHED",
            message=(
                "Target table already exists. "
                "Source and target column counts match. "
                "Data will be loaded using the "
                "existing target table schema."
            ),
            table_name=table_name,
            target_exists=True,
            auto_detect=auto_detect,
            source_count=source_count,
            target_count=target_count,
            mapping_count=mapping_count,
            source_columns=source_columns,
            target_columns=target_columns,
            mapped_columns=mapped_columns
        )

    # ==================================================
    # CASE 1.1: TABLE DOES NOT EXIST
    # AUTO DETECT = TRUE
    # ==================================================

    if auto_detect:

        return build_schema_result(
            action="CREATE_AUTO",
            reason="AUTO_SCHEMA_SELECTED",
            message=(
                "Target table does not exist. "
                "Automatic schema detection is enabled. "
                "Table will be created using "
                "the source file schema."
            ),
            table_name=table_name,
            target_exists=False,
            auto_detect=True,
            source_count=source_count,
            mapping_count=mapping_count,
            source_columns=source_columns,
            target_columns=source_columns,
            mapped_columns=mapped_columns
        )

    # ==================================================
    # CASE 1.4: TABLE DOES NOT EXIST
    # AUTO DETECT = FALSE
    # COLUMN MAPPING NOT PROVIDED
    # ==================================================

    if not column_mapping:

        return build_schema_result(
            action="SKIP",
            reason="COLUMN_MAPPING_MISSING",
            message=(
                "Target table does not exist. "
                "Automatic schema detection is disabled. "
                "Looking for column mapping, "
                "but column mapping was not provided. "
                "Table creation and data loading skipped."
            ),
            table_name=table_name,
            target_exists=False,
            auto_detect=False,
            source_count=source_count,
            mapping_count=0,
            source_columns=source_columns
        )

    # ==================================================
    # CASE 1.3: TABLE DOES NOT EXIST
    # AUTO DETECT = FALSE
    # FILE AND MAPPING COLUMN COUNTS DIFFER
    # ==================================================

    if source_count != mapping_count:

        return build_schema_result(
            action="SKIP",
            reason="MAPPING_COLUMN_COUNT_MISMATCH",
            message=(
                "Target table does not exist. "
                "Automatic schema detection is disabled. "
                "Column mapping was provided. "
                f"Source column count: {source_count}. "
                f"Mapping column count: {mapping_count}. "
                "Column counts do not match. "
                "Table creation and data loading skipped."
            ),
            table_name=table_name,
            target_exists=False,
            auto_detect=False,
            source_count=source_count,
            mapping_count=mapping_count,
            source_columns=source_columns,
            mapped_columns=mapped_columns
        )

    # ==================================================
    # CASE 1.2: TABLE DOES NOT EXIST
    # AUTO DETECT = FALSE
    # FILE AND MAPPING COLUMN COUNTS MATCH
    # ==================================================

    return build_schema_result(
        action="CREATE_MAPPED",
        reason="MAPPED_SCHEMA_SELECTED",
        message=(
            "Target table does not exist. "
            "Automatic schema detection is disabled. "
            "Column mapping was provided. "
            "Source and mapping column counts match. "
            "Table will be created using "
            "the configured column mapping."
        ),
        table_name=table_name,
        target_exists=False,
        auto_detect=False,
        source_count=source_count,
        mapping_count=mapping_count,
        source_columns=source_columns,
        target_columns=mapped_columns,
        mapped_columns=mapped_columns
    )


# ======================================================
# QUOTE COLUMN IDENTIFIER
# ======================================================

def quote_column(column_name):

    return (
        "`"
        + column_name.replace("`", "``")
        + "`"
    )


# ======================================================
# VALIDATE FRAMEWORK METADATA SCHEMA
# ======================================================

def validate_metadata_schema(
    source_df,
    target_df
):

    source_metadata = {
        field.name: field.dataType
        for field in get_metadata_fields(source_df)
    }

    target_metadata = {
        field.name: field.dataType
        for field in get_metadata_fields(target_df)
    }

    if source_metadata != target_metadata:

        source_details = {
            name: datatype.simpleString()
            for name, datatype
            in source_metadata.items()
        }

        target_details = {
            name: datatype.simpleString()
            for name, datatype
            in target_metadata.items()
        }

        error_message = (
            "METADATA_SCHEMA_MISMATCH: "
            f"Source metadata: {source_details}. "
            f"Target metadata: {target_details}. "
            "Data loading prevented."
        )

        logger.error(error_message)

        raise ValueError(error_message)

    logger.info(
        "Metadata schema validation successful"
    )

    return True


# ======================================================
# BUILD VALIDATION FAILURE DETAILS
# ======================================================

def build_validation_failure(
    error_code,
    column_info,
    failed_records,
    reason
):

    return {
        "error_code": error_code,
        "column_position": (
            column_info["column_position"]
        ),
        "source_column": (
            column_info["source_column"]
        ),
        "target_column": (
            column_info["target_column"]
        ),
        "source_datatype": (
            column_info["source_datatype"]
        ),
        "target_datatype": (
            column_info["target_datatype"]
        ),
        "target_nullable": (
            column_info["target_nullable"]
        ),
        "failed_records": failed_records,
        "reason": reason
    }


# ======================================================
# BUILD FAILURE COUNT EXPRESSION
# ======================================================

def build_failure_count(
    failure_condition,
    alias_name
):

    return F.coalesce(
        F.sum(
            F.when(
                failure_condition,
                F.lit(1)
            ).otherwise(
                F.lit(0)
            )
        ),
        F.lit(0)
    ).alias(alias_name)


# ======================================================
# MAP SOURCE COLUMNS TO TARGET SCHEMA
# ======================================================
#
# Responsibilities:
#
# 1. Match source and target column counts.
# 2. Map columns by position.
# 3. Convert source values to target datatypes.
# 4. Validate datatype conversion.
# 5. Validate configured nullability.
# 6. Identify every failing column.
# 7. Calculate failed record counts per column.
# 8. Preserve framework metadata columns.
# 9. Return the prepared Bronze DataFrame.
#
# ======================================================

def map_columns_to_schema(
    df,
    target_schema,
    runtime_config=None
):

    logger.info(
        "Starting source-to-target column mapping"
    )

    # --------------------------------------------------
    # GET PIPELINE AND TARGET TABLE INFORMATION
    # --------------------------------------------------

    pipeline_name = None

    table_name = None

    if runtime_config is not None:

        pipeline_name = (
            runtime_config["pipeline"]["pipeline"]["name"]
        )

        table_name = get_target_table(
            runtime_config
        )

    # --------------------------------------------------
    # GET SOURCE AND TARGET BUSINESS FIELDS
    # --------------------------------------------------

    source_fields = get_business_fields(df)

    if isinstance(target_schema, T.StructType):

        target_fields = target_schema.fields

    else:

        target_fields = list(target_schema)

    source_count = len(source_fields)

    target_count = len(target_fields)

    logger.info(
        "Pipeline: %s",
        pipeline_name
    )

    logger.info(
        "Target table: %s",
        table_name
    )

    logger.info(
        "Source business column count: %s",
        source_count
    )

    logger.info(
        "Target business column count: %s",
        target_count
    )

    # --------------------------------------------------
    # VALIDATE COLUMN COUNT
    # --------------------------------------------------

    if source_count != target_count:

        error_message = (
            "COLUMN_MAPPING_COUNT_MISMATCH: "
            f"Pipeline: {pipeline_name}. "
            f"Target table: {table_name}. "
            f"Source column count: {source_count}. "
            f"Target column count: {target_count}. "
            "Data loading prevented."
        )

        logger.error(error_message)

        raise ValueError(error_message)

    # --------------------------------------------------
    # INITIALIZE VALIDATION COLLECTIONS
    # --------------------------------------------------

    mapped_expressions = []

    validation_expressions = []

    validation_columns = []

    # ==================================================
    # PREPARE COLUMN MAPPING AND VALIDATION EXPRESSIONS
    # ==================================================

    for index, (source_field, target_field) in enumerate(
        zip(source_fields, target_fields)
    ):

        source_column = source_field.name

        target_column = target_field.name

        source_datatype = (
            source_field.dataType.simpleString()
        )

        target_datatype = (
            target_field.dataType.simpleString()
        )

        target_nullable = target_field.nullable

        logger.info(
            "Validating column %s | "
            "Source: %s (%s) | "
            "Target: %s (%s) | "
            "Nullable: %s",
            index + 1,
            source_column,
            source_datatype,
            target_column,
            target_datatype,
            target_nullable
        )

        # ----------------------------------------------
        # GET ORIGINAL SOURCE COLUMN
        # ----------------------------------------------

        original_column = F.col(
            quote_column(source_column)
        )

        # ----------------------------------------------
        # CONVERT SOURCE COLUMN TO TARGET DATATYPE
        # ----------------------------------------------

        if source_field.dataType == target_field.dataType:

            converted_column = original_column

        else:

            converted_column = F.expr(
                f"TRY_CAST("
                f"{quote_column(source_column)} "
                f"AS {target_datatype})"
            )

        # ----------------------------------------------
        # DATATYPE VALIDATION
        # ----------------------------------------------
        #
        # A non-NULL source value that becomes NULL
        # after conversion is a datatype failure.
        #
        # Genuine source NULL values are not
        # considered datatype failures.
        # ----------------------------------------------

        datatype_failure = (
            original_column.isNotNull()
            &
            converted_column.isNull()
        )

        # ----------------------------------------------
        # NULLABILITY VALIDATION
        # ----------------------------------------------
        #
        # nullable = true:
        #     NULL source values are accepted.
        #
        # nullable = false:
        #     NULL source values are rejected.
        # ----------------------------------------------

        if target_nullable:

            nullability_failure = F.lit(False)

        else:

            nullability_failure = (
                original_column.isNull()
            )

        # ----------------------------------------------
        # CREATE UNIQUE AGGREGATION ALIASES
        # ----------------------------------------------

        datatype_error_alias = (
            f"datatype_error_{index}"
        )

        nullability_error_alias = (
            f"nullability_error_{index}"
        )

        # ----------------------------------------------
        # PREPARE DATATYPE FAILURE COUNT
        # ----------------------------------------------

        validation_expressions.append(
            build_failure_count(
                failure_condition=datatype_failure,
                alias_name=datatype_error_alias
            )
        )

        # ----------------------------------------------
        # PREPARE NULLABILITY FAILURE COUNT
        # ----------------------------------------------

        validation_expressions.append(
            build_failure_count(
                failure_condition=nullability_failure,
                alias_name=nullability_error_alias
            )
        )

        # ----------------------------------------------
        # STORE COLUMN VALIDATION INFORMATION
        # ----------------------------------------------

        validation_columns.append({
            "column_position": index + 1,
            "source_column": source_column,
            "target_column": target_column,
            "source_datatype": source_datatype,
            "target_datatype": target_datatype,
            "target_nullable": target_nullable,
            "datatype_error_alias": datatype_error_alias,
            "nullability_error_alias": (
                nullability_error_alias
            )
        })

        # ----------------------------------------------
        # PREPARE FINAL MAPPED COLUMN
        # ----------------------------------------------

        mapped_expressions.append(
            converted_column.alias(target_column)
        )

    # ==================================================
    # EXECUTE ALL COLUMN VALIDATIONS
    # ==================================================
    #
    # Execute a single Spark aggregation to calculate
    # failure counts for every mapped business column.
    #
    # No separate Spark action is required per column.
    # ==================================================

    validation_failures = []

    if validation_expressions:

        logger.info(
            "Executing datatype and nullability "
            "validation for %s columns",
            source_count
        )

        try:

            validation_result = df.agg(
                *validation_expressions
            ).first().asDict()

        except Exception as error:

            error_details = {
                "error_code": (
                    "SCHEMA_VALIDATION_EXECUTION_FAILED"
                ),
                "pipeline_name": pipeline_name,
                "target_table": table_name,
                "column_mappings": validation_columns,
                "spark_error_type": (
                    type(error).__name__
                ),
                "action": "DATA_LOADING_PREVENTED"
            }

            error_message = (
                "SCHEMA_VALIDATION_EXECUTION_FAILED: "
                + json.dumps(
                    error_details,
                    indent=2
                )
            )

            logger.error(error_message)

            raise ValueError(error_message) from error

        # ==============================================
        # ANALYZE VALIDATION RESULT FOR EVERY COLUMN
        # ==============================================

        for column_info in validation_columns:

            datatype_failed_records = int(
                validation_result.get(
                    column_info["datatype_error_alias"],
                    0
                ) or 0
            )

            nullability_failed_records = int(
                validation_result.get(
                    column_info["nullability_error_alias"],
                    0
                ) or 0
            )

            source_column = (
                column_info["source_column"]
            )

            target_column = (
                column_info["target_column"]
            )

            # ==========================================
            # DATATYPE VALIDATION FAILURE
            # ==========================================

            if datatype_failed_records > 0:

                failure = build_validation_failure(
                    error_code=(
                        "DATATYPE_VALIDATION_FAILED"
                    ),
                    column_info=column_info,
                    failed_records=datatype_failed_records,
                    reason=(
                        "Non-NULL source value cannot "
                        "be converted to target datatype"
                    )
                )

                validation_failures.append(failure)

                logger.error(
                    "DATATYPE_VALIDATION_FAILED | "
                    "Pipeline: %s | "
                    "Target table: %s | "
                    "Source column: %s | "
                    "Target column: %s | "
                    "Source datatype: %s | "
                    "Target datatype: %s | "
                    "Failed records: %s",
                    pipeline_name,
                    table_name,
                    source_column,
                    target_column,
                    column_info["source_datatype"],
                    column_info["target_datatype"],
                    datatype_failed_records
                )

            # ==========================================
            # NULLABILITY VALIDATION FAILURE
            # ==========================================

            if nullability_failed_records > 0:

                failure = build_validation_failure(
                    error_code=(
                        "NULLABILITY_VALIDATION_FAILED"
                    ),
                    column_info=column_info,
                    failed_records=nullability_failed_records,
                    reason=(
                        "NULL source value found in "
                        "non-nullable target column"
                    )
                )

                validation_failures.append(failure)

                logger.error(
                    "NULLABILITY_VALIDATION_FAILED | "
                    "Pipeline: %s | "
                    "Target table: %s | "
                    "Source column: %s | "
                    "Target column: %s | "
                    "Nullable: %s | "
                    "Failed records: %s",
                    pipeline_name,
                    table_name,
                    source_column,
                    target_column,
                    column_info["target_nullable"],
                    nullability_failed_records
                )

            # ==========================================
            # SUCCESSFUL COLUMN VALIDATION
            # ==========================================

            if (
                datatype_failed_records == 0
                and
                nullability_failed_records == 0
            ):

                logger.info(
                    "COLUMN_VALIDATION_SUCCESS | "
                    "Source column: %s | "
                    "Target column: %s | "
                    "Target datatype: %s | "
                    "Nullable: %s",
                    source_column,
                    target_column,
                    column_info["target_datatype"],
                    column_info["target_nullable"]
                )

    # ==================================================
    # HANDLE ALL VALIDATION FAILURES
    # ==================================================

    if validation_failures:

        failed_columns = sorted({
            failure["target_column"]
            for failure in validation_failures
        })

        error_details = {
            "error_code": (
                "DATATYPE_OR_NULLABILITY_VALIDATION_FAILED"
            ),
            "pipeline_name": pipeline_name,
            "target_table": table_name,
            "source_column_count": source_count,
            "target_column_count": target_count,
            "failed_column_count": len(failed_columns),
            "failed_columns": failed_columns,
            "validation_failures": validation_failures,
            "action": "DATA_LOADING_PREVENTED"
        }

        error_message = (
            "DATATYPE_OR_NULLABILITY_VALIDATION_FAILED: "
            + json.dumps(
                error_details,
                indent=2
            )
        )

        logger.error(error_message)

        raise ValueError(error_message)

    # ==================================================
    # PRESERVE FRAMEWORK METADATA COLUMNS
    # ==================================================

    for field in get_metadata_fields(df):

        mapped_expressions.append(
            F.col(
                quote_column(field.name)
            )
        )

    # ==================================================
    # BUILD FINAL MAPPED DATAFRAME
    # ==================================================

    mapped_df = df.select(
        *mapped_expressions
    )

    logger.info(
        "========================================"
    )

    logger.info(
        "Column mapping completed successfully"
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
        "Source business columns: %s",
        source_count
    )

    logger.info(
        "Target business columns: %s",
        target_count
    )

    logger.info(
        "Failed columns: 0"
    )

    logger.info(
        "Final mapped schema: %s",
        mapped_df.schema.simpleString()
    )

    logger.info(
        "========================================"
    )

    return mapped_df


# ======================================================
# PREPARE BRONZE DATAFRAME
# ======================================================

def prepare_bronze_dataframe(
    spark,
    df,
    runtime_config,
    schema_result
):

    action = schema_result["action"]

    table_name = schema_result["table_name"]

    logger.info(
        "Preparing Bronze DataFrame"
    )

    logger.info(
        "Schema action: %s",
        action
    )

    logger.info(
        "Target table: %s",
        table_name
    )

    # ==================================================
    # CASE 1.3, 1.4 AND 2.2
    # SKIP TABLE CREATION OR DATA LOADING
    # ==================================================

    if action == "SKIP":

        logger.warning(
            "Bronze DataFrame preparation skipped"
        )

        logger.warning(
            "Reason: %s",
            schema_result["reason"]
        )

        logger.warning(
            "Message: %s",
            schema_result["message"]
        )

        return None

    # ==================================================
    # CASE 1.1
    # CREATE TABLE USING AUTOMATIC SOURCE SCHEMA
    # ==================================================

    if action == "CREATE_AUTO":

        logger.info(
            "Using automatically detected source schema"
        )

        logger.info(
            "Source schema: %s",
            df.schema.simpleString()
        )

        return df

    # ==================================================
    # CASE 1.2
    # CREATE TABLE USING CONFIGURED COLUMN MAPPING
    # ==================================================

    if action == "CREATE_MAPPED":

        logger.info(
            "Preparing DataFrame using "
            "configured column mapping"
        )

        target_schema = build_target_schema(
            runtime_config
        )

        mapped_df = map_columns_to_schema(
            df=df,
            target_schema=target_schema,
            runtime_config=runtime_config
        )

        return mapped_df

    # ==================================================
    # CASE 2.1
    # LOAD USING EXISTING TARGET TABLE SCHEMA
    # ==================================================

    if action == "LOAD_EXISTING":

        logger.info(
            "Preparing DataFrame using "
            "existing target table schema"
        )

        target_df = spark.table(
            table_name
        )

        # ----------------------------------------------
        # VALIDATE METADATA COLUMNS
        # ----------------------------------------------

        validate_metadata_schema(
            source_df=df,
            target_df=target_df
        )

        # ----------------------------------------------
        # GET EXISTING TARGET BUSINESS SCHEMA
        # ----------------------------------------------

        target_schema = T.StructType(
            get_business_fields(target_df)
        )

        # ----------------------------------------------
        # MAP SOURCE DATA TO EXISTING TARGET SCHEMA
        # ----------------------------------------------

        mapped_df = map_columns_to_schema(
            df=df,
            target_schema=target_schema,
            runtime_config=runtime_config
        )

        # ----------------------------------------------
        # MATCH TARGET TABLE COLUMN ORDER
        # ----------------------------------------------

        mapped_df = mapped_df.select(
            *[
                F.col(quote_column(column))
                for column in target_df.columns
            ]
        )

        logger.info(
            "Prepared DataFrame matches "
            "existing target column order"
        )

        return mapped_df

    # ==================================================
    # INVALID SCHEMA ACTION
    # ==================================================

    raise ValueError(
        "UNSUPPORTED_SCHEMA_ACTION: "
        f"{action}"
    )


# ======================================================
# VALIDATE RAW SOURCE SCHEMA
# ======================================================
#
# Main schema validation method called by the
# Bronze pipeline execution notebook.
#
# ======================================================

def validate_raw_schema(
    df,
    runtime_config,
    spark=None
):

    if spark is None:

        spark = df.sparkSession

    logger.info(
        "Starting raw source schema validation"
    )

    return determine_schema_action(
        spark=spark,
        df=df,
        runtime_config=runtime_config
    )


# ======================================================
# APPLY TARGET SCHEMA
# ======================================================
#
# Compatibility wrapper for existing framework calls.
#
# ======================================================

def apply_target_schema(
    df,
    runtime_config,
    spark=None,
    schema_result=None
):

    if spark is None:

        spark = df.sparkSession

    if schema_result is None:

        schema_result = validate_raw_schema(
            df=df,
            runtime_config=runtime_config,
            spark=spark
        )

    return prepare_bronze_dataframe(
        spark=spark,
        df=df,
        runtime_config=runtime_config,
        schema_result=schema_result
    )

# ======================================================
# VALIDATE KAFKA STREAMING ENVELOPE SCHEMA
# ======================================================

def validate_streaming_schema(spark, df, runtime_config):
    """Validate schema metadata only; never execute a streaming action."""

    pipeline = runtime_config["pipeline"]
    source = pipeline["source"]

    if source.get("type") != "kafka" or source.get("execution_mode") != "streaming":
        raise ValueError("Kafka streaming execution mode is required")

    if not df.isStreaming:
        raise ValueError("Expected a streaming DataFrame")

    expected = {
        "_kafka_key": T.StringType(),
        "_kafka_value": T.StringType(),
        "_kafka_topic": T.StringType(),
        "_kafka_partition": T.IntegerType(),
        "_kafka_offset": T.LongType(),
        "_kafka_timestamp": T.TimestampType(),
        "_kafka_timestamp_type": T.IntegerType()
    }

    if pipeline["bronze"].get("metadata", {}).get("enabled", False):
        expected.update({
            "_run_id": T.StringType(),
            "_pipeline_name": T.StringType(),
            "_source_file": T.StringType(),
            "_ingestion_ts": T.TimestampType()
        })

    fields = df.schema.fields
    actual = {field.name: field.dataType for field in fields}

    if len(fields) != len(actual) or actual != expected:
        raise ValueError("Kafka streaming envelope schema mismatch: "
                         f"expected={expected}, actual={actual}")

    target_table = get_target_table(runtime_config)

    if table_exists(spark, target_table):
        target_fields = spark.table(target_table).schema.fields
        target = {field.name: field.dataType for field in target_fields}

        if len(target_fields) != len(target) or target != actual:
            raise ValueError("Kafka streaming Bronze target schema mismatch: "
                             f"target={target}, source={actual}")

    logger.info("Kafka streaming envelope schema validated: %s", target_table)

    return df
