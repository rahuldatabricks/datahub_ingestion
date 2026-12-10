import re


# ======================================================
# SUPPORTED CONFIGURATION VALUES
# ======================================================

SUPPORTED_FORMATS = {
    "csv",
    "txt",
    "text",
    "orc",
    "avro",
    "parquet"
}

SUPPORTED_BRONZE_MODES = {
    "append",
    "overwrite"
}

SUPPORTED_SILVER_MODES = {
    "append",
    "overwrite",
    "scd1"
}

SUPPORTED_DQ_CHECKS = {
    "null_check",
    "duplicate_check",
    "datatype_check"
}

SUPPORTED_DQ_ACTIONS = {
    "quarantine",
    "fail",
    "warn"
}

SUPPORTED_TRANSFORMATIONS = {
    "trim",
    "initcap"
}

SUPPORTED_DATA_TYPES = {
    "string",
    "integer",
    "long",
    "double",
    "boolean",
    "date",
    "timestamp"
}

METADATA_COLUMNS = {
    "_run_id",
    "_pipeline_name",
    "_source_file",
    "_ingestion_ts"
}


# ======================================================
# VALIDATE REQUIRED KEYS
# ======================================================

def require_keys(config, required_keys, section):

    if not isinstance(config, dict):

        raise ValueError(
            f"{section} must be a dictionary"
        )

    missing_keys = [
        key
        for key in required_keys
        if key not in config
    ]

    if missing_keys:

        raise ValueError(
            f"Missing keys in {section}: {missing_keys}"
        )


# ======================================================
# VALIDATE IDENTIFIER
# ======================================================

def validate_identifier(value, field):

    if (
        not isinstance(value, str)
        or not re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]*",
            value
        )
    ):

        raise ValueError(
            f"Invalid identifier in {field}: {value}"
        )


# ======================================================
# VALIDATE BOOLEAN
# ======================================================

def validate_boolean(value, field):

    if not isinstance(value, bool):

        raise ValueError(
            f"{field} must be true or false"
        )


# ======================================================
# VALIDATE COLUMN REFERENCES
# ======================================================

def validate_columns(
    columns,
    schema_columns,
    section
):

    if not isinstance(columns, list) or not columns:

        raise ValueError(
            f"{section} must contain "
            "a non-empty column list"
        )

    for column in columns:

        validate_identifier(
            column,
            section
        )

        if (
            schema_columns is not None
            and column not in schema_columns
        ):

            raise ValueError(
                f"Unknown column in {section}: "
                f"{column}"
            )

    if len(columns) != len(set(columns)):

        raise ValueError(
            f"Repeated columns in {section}"
        )


# ======================================================
# VALIDATE DATATYPE
# ======================================================

def validate_data_type(data_type):

    if not isinstance(data_type, str):

        raise ValueError(
            "Datatype must be a string"
        )

    if data_type in SUPPORTED_DATA_TYPES:

        return

    decimal_match = re.fullmatch(
        r"decimal\((\d+),(\d+)\)",
        data_type
    )

    if decimal_match:

        precision = int(
            decimal_match.group(1)
        )

        scale = int(
            decimal_match.group(2)
        )

        if (
            1 <= precision <= 38
            and 0 <= scale <= precision
        ):

            return

    raise ValueError(
        f"Unsupported datatype: {data_type}"
    )


# ======================================================
# VALIDATE ENVIRONMENT CONFIGURATION
# ======================================================

def validate_environment(environment_config):

    require_keys(
        environment_config,
        [
            "environment",
            "catalog",
            "schemas",
            "volumes",
            "audit"
        ],
        "environment"
    )

    validate_identifier(
        environment_config["catalog"],
        "catalog"
    )

    # --------------------------------------------------
    # VALIDATE SCHEMAS
    # --------------------------------------------------

    require_keys(
        environment_config["schemas"],
        [
            "landing",
            "bronze",
            "silver",
            "audit",
            "quarantine"
        ],
        "schemas"
    )

    for name in environment_config["schemas"].values():

        validate_identifier(
            name,
            "schemas"
        )

    # --------------------------------------------------
    # VALIDATE VOLUMES
    # --------------------------------------------------

    require_keys(
        environment_config["volumes"],
        [
            "source_files",
            "config_files",
            "archive_files",
            "checkpoints",
            "rejected_files"
        ],
        "volumes"
    )

    for key, path in environment_config["volumes"].items():

        if (
            not isinstance(path, str)
            or not path.startswith("/Volumes/")
        ):

            raise ValueError(
                f"Invalid volume path: {key}"
            )

        if ".." in path.split("/"):

            raise ValueError(
                f"Invalid volume path: {path}"
            )

    # --------------------------------------------------
    # VALIDATE AUDIT TABLES
    # --------------------------------------------------

    require_keys(
        environment_config["audit"],
        [
            "execution_table",
            "step_table",
            "file_table",
            "watermark_table"
        ],
        "environment.audit"
    )

    for table in environment_config["audit"].values():

        if not isinstance(table, str):

            raise ValueError(
                "Invalid audit table name"
            )

        parts = table.split(".")

        if len(parts) != 3:

            raise ValueError(
                f"Expected fully qualified table: "
                f"{table}"
            )

        for part in parts:

            validate_identifier(
                part,
                "audit table"
            )


# ======================================================
# VALIDATE PIPELINE CONFIGURATION
# ======================================================

def validate_pipeline(pipeline_config):

    require_keys(
        pipeline_config,
        [
            "version",
            "pipeline",
            "source",
            "schema",
            "bronze",
            "data_quality",
            "transformations",
            "silver",
            "quarantine",
            "audit",
            "checkpoint",
            "archive",
            "schedule"
        ],
        "pipeline configuration"
    )

    # --------------------------------------------------
    # VALIDATE CONFIGURATION VERSION
    # --------------------------------------------------

    if (
        type(pipeline_config["version"]) is not int
        or pipeline_config["version"] != 1
    ):

        raise ValueError(
            "Unsupported configuration version"
        )

    # --------------------------------------------------
    # VALIDATE PIPELINE IDENTITY
    # --------------------------------------------------

    pipeline = pipeline_config["pipeline"]

    require_keys(
        pipeline,
        [
            "name",
            "description",
            "enabled"
        ],
        "pipeline"
    )

    validate_identifier(
        pipeline["name"],
        "pipeline.name"
    )

    # --------------------------------------------------
    # VALIDATE ENABLED FLAGS
    # --------------------------------------------------

    enabled_sections = [
        "pipeline",
        "bronze",
        "data_quality",
        "transformations",
        "silver",
        "quarantine",
        "audit",
        "checkpoint",
        "archive",
        "schedule"
    ]

    for section in enabled_sections:

        require_keys(
            pipeline_config[section],
            ["enabled"],
            section
        )

        validate_boolean(
            pipeline_config[section]["enabled"],
            f"{section}.enabled"
        )

    # --------------------------------------------------
    # VALIDATE SOURCE CONFIGURATION
    # --------------------------------------------------

    source = pipeline_config["source"]

    require_keys(
        source,
        [
            "type",
            "format",
            "directory",
            "file_pattern",
            "options"
        ],
        "source"
    )

    if source["type"] != "file":

        raise ValueError(
            "Only file-based ingestion is supported"
        )

    if source["format"] not in SUPPORTED_FORMATS:

        raise ValueError(
            f"Unsupported format: {source['format']}"
        )

    # Validate source directory.

    directory = source["directory"]

    if (
        not isinstance(directory, str)
        or not directory
        or directory.startswith("/")
        or any(
            part in ("", ".", "..")
            for part in directory.split("/")
        )
        or not re.fullmatch(
            r"[A-Za-z0-9_/-]+",
            directory
        )
    ):

        raise ValueError(
            "Invalid source directory"
        )

    # Validate file pattern.

    pattern = source["file_pattern"]

    if (
        not isinstance(pattern, str)
        or not pattern
        or "/" in pattern
        or "\\" in pattern
        or pattern in (".", "..")
    ):

        raise ValueError(
            "Invalid file pattern"
        )

    # Validate source reader options.

    options = source["options"]

    if not isinstance(options, dict):

        raise ValueError(
            "source.options must be a dictionary"
        )

    if source["format"] == "csv":

        for key in ("header", "inferSchema"):

            if key in options:

                validate_boolean(
                    options[key],
                    f"source.options.{key}"
                )

        delimiter = options.get(
            "delimiter",
            ","
        )

        if (
            not isinstance(delimiter, str)
            or not delimiter
        ):

            raise ValueError(
                "Invalid CSV delimiter"
            )

    # ==================================================
    # VALIDATE SCHEMA CONFIGURATION
    # ==================================================

    schema = pipeline_config["schema"]

    if not isinstance(schema, dict):

        raise ValueError(
            "schema must be a dictionary"
        )

    # Validate schema configuration flags.

    schema_flags = (
        ("auto_detect", False),
        ("enforcement", True),
        ("evolution", False)
    )

    for key, default in schema_flags:

        validate_boolean(
            schema.get(key, default),
            f"schema.{key}"
        )

    if schema.get("evolution", False):

        raise ValueError(
            "Schema evolution is not supported"
        )

    # --------------------------------------------------
    # COLUMN MAPPING IS OPTIONAL
    # --------------------------------------------------
    #
    # Do not reject the pipeline if mapping is missing.
    #
    # Runtime schema manager will determine:
    #
    # 1. Whether the target table exists.
    # 2. Whether auto_detect is enabled.
    # 3. Whether column mapping is available.
    # 4. Whether column counts match.
    #
    # Missing mapping will be logged during execution.
    # --------------------------------------------------

    columns = schema.get(
        "columns",
        []
    )

    if columns is None:

        columns = []

    if not isinstance(columns, list):

        raise ValueError(
            "schema.columns must be a list"
        )

    seen_columns = set()

    for column in columns:

        require_keys(
            column,
            [
                "name",
                "type",
                "nullable"
            ],
            "schema.columns"
        )

        validate_identifier(
            column["name"],
            "schema.columns.name"
        )

        validate_data_type(
            column["type"]
        )

        validate_boolean(
            column["nullable"],
            "schema.columns.nullable"
        )

        normalized_name = column["name"].lower()

        if normalized_name in METADATA_COLUMNS:

            raise ValueError(
                f"Reserved mapped column: "
                f"{column['name']}"
            )

        if normalized_name in seen_columns:

            raise ValueError(
                f"Duplicate mapped column: "
                f"{column['name']}"
            )

        seen_columns.add(
            normalized_name
        )

    # Actual target columns are determined at runtime.
    #
    # Existing table schema takes precedence over
    # configured column mapping.

    schema_columns = None

    # --------------------------------------------------
    # VALIDATE BRONZE CONFIGURATION
    # --------------------------------------------------

    bronze = pipeline_config["bronze"]

    require_keys(
        bronze,
        [
            "table",
            "write_mode",
            "metadata"
        ],
        "bronze"
    )

    validate_identifier(
        bronze["table"],
        "bronze.table"
    )

    if bronze["write_mode"] not in SUPPORTED_BRONZE_MODES:

        raise ValueError(
            f"Invalid Bronze mode: "
            f"{bronze['write_mode']}"
        )

    require_keys(
        bronze["metadata"],
        ["enabled"],
        "bronze.metadata"
    )

    validate_boolean(
        bronze["metadata"]["enabled"],
        "bronze.metadata.enabled"
    )

    # --------------------------------------------------
    # VALIDATE DATA QUALITY CONFIGURATION
    # --------------------------------------------------

    data_quality = pipeline_config["data_quality"]

    require_keys(
        data_quality,
        ["checks"],
        "data_quality"
    )

    if not isinstance(data_quality["checks"], list):

        raise ValueError(
            "DQ checks must be a list"
        )

    check_names = set()

    for check in data_quality["checks"]:

        require_keys(
            check,
            [
                "name",
                "type",
                "threshold",
                "action"
            ],
            "data_quality.checks"
        )

        validate_identifier(
            check["name"],
            "DQ check name"
        )

        if check["name"] in check_names:

            raise ValueError(
                "Duplicate DQ check name"
            )

        check_names.add(
            check["name"]
        )

        if check["type"] not in SUPPORTED_DQ_CHECKS:

            raise ValueError(
                f"Unsupported DQ check: "
                f"{check['type']}"
            )

        if (
            type(check["threshold"]) is not int
            or check["threshold"] < 0
        ):

            raise ValueError(
                "DQ threshold must be "
                "a non-negative integer"
            )

        if check["action"] not in SUPPORTED_DQ_ACTIONS:

            raise ValueError(
                f"Invalid DQ action: "
                f"{check['action']}"
            )

        if check["type"] in {
            "null_check",
            "duplicate_check"
        }:

            validate_columns(
                check.get("columns"),
                schema_columns,
                check["name"]
            )

        if check["type"] == "duplicate_check":

            if (
                check.get("duplicate_policy")
                != "keep_one_identical"
            ):

                raise ValueError(
                    "Unsupported duplicate policy"
                )

        if (
            data_quality["enabled"]
            and check["action"] == "quarantine"
            and not pipeline_config["quarantine"]["enabled"]
        ):

            raise ValueError(
                "Quarantine action requires "
                "quarantine enabled"
            )

    # --------------------------------------------------
    # VALIDATE TRANSFORMATION CONFIGURATION
    # --------------------------------------------------

    transformations = pipeline_config[
        "transformations"
    ]

    require_keys(
        transformations,
        ["rules"],
        "transformations"
    )

    if not isinstance(transformations["rules"], list):

        raise ValueError(
            "Transformation rules must be a list"
        )

    for rule in transformations["rules"]:

        require_keys(
            rule,
            [
                "type",
                "columns"
            ],
            "transformation rule"
        )

        if rule["type"] not in SUPPORTED_TRANSFORMATIONS:

            raise ValueError(
                f"Unsupported transformation: "
                f"{rule['type']}"
            )

        validate_columns(
            rule["columns"],
            schema_columns,
            "transformations"
        )

    # --------------------------------------------------
    # VALIDATE SILVER CONFIGURATION
    # --------------------------------------------------

    silver = pipeline_config["silver"]

    require_keys(
        silver,
        [
            "table",
            "write_mode"
        ],
        "silver"
    )

    validate_identifier(
        silver["table"],
        "silver.table"
    )

    if silver["write_mode"] not in SUPPORTED_SILVER_MODES:

        raise ValueError(
            f"Invalid Silver mode: "
            f"{silver['write_mode']}"
        )

    if (
        silver["enabled"]
        and silver["write_mode"] == "scd1"
    ):

        validate_columns(
            silver.get("primary_keys"),
            schema_columns,
            "silver.primary_keys"
        )

    # --------------------------------------------------
    # VALIDATE QUARANTINE CONFIGURATION
    # --------------------------------------------------

    quarantine = pipeline_config["quarantine"]

    require_keys(
        quarantine,
        ["table"],
        "quarantine"
    )

    validate_identifier(
        quarantine["table"],
        "quarantine.table"
    )

    # --------------------------------------------------
    # VALIDATE CHECKPOINT CONFIGURATION
    # --------------------------------------------------

    checkpoint = pipeline_config["checkpoint"]

    require_keys(
        checkpoint,
        ["strategy"],
        "checkpoint"
    )

    if checkpoint["enabled"]:

        if checkpoint["strategy"] != "file_tracking":

            raise ValueError(
                "Only file_tracking is supported"
            )

        if not pipeline_config["audit"]["enabled"]:

            raise ValueError(
                "File tracking requires audit enabled"
            )

    # --------------------------------------------------
    # VALIDATE SCHEDULE CONFIGURATION
    # --------------------------------------------------

    schedule = pipeline_config["schedule"]

    if schedule["enabled"]:

        require_keys(
            schedule,
            [
                "cron",
                "timezone"
            ],
            "schedule"
        )


# ======================================================
# MAIN CONFIGURATION VALIDATION ENTRY POINT
# ======================================================

def validate_config(
    environment_config,
    pipeline_config
):

    validate_environment(
        environment_config
    )

    validate_pipeline(
        pipeline_config
    )

    return True