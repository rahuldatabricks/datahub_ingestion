'''
This is the main orchestration module for registration.
This is our main registration engine. It calls all the supporting modules and decides whether a Job needs to be created, refreshed, skipped or paused.

'''
import uuid
import logging

from pathlib import Path
from collections import Counter
from datetime import datetime, timezone

from bootstrap import get_notebook_path

from framework.config_loader import (
    load_yaml,
    load_config
)

from framework.config_discovery import (
    discover_pipeline_configs
)

from framework.config_version_manager import (
    generate_config_hash,
    publish_registered_config
)

from framework.pipeline_builder import (
    validate_job_config,
    is_pipeline_enabled,
    get_job_name,
    build_job_definition
)

from framework.pipeline_registry import (
    initialize_registry_tables,
    get_all_registered_pipelines,
    save_pipeline_registration,
    log_registration_event
)

from framework.job_manager import JobManager


logger = logging.getLogger(__name__)


# ======================================================
# COMMON METHOD: CURRENT UTC TIME
# ======================================================

def utc_now():

    return datetime.now(timezone.utc)


# ======================================================
# VALIDATE REGISTRATION PARAMETERS
# ======================================================

def validate_registration_parameters(
    registration_mode,
    pipeline_name
):

    if not isinstance(registration_mode, str):

        raise ValueError(
            "Registration mode must be a string"
        )

    registration_mode = (
        registration_mode.strip().upper()
    )

    if registration_mode not in ["PLAN", "APPLY"]:

        raise ValueError(
            f"Invalid registration mode: "
            f"{registration_mode}"
        )

    if not isinstance(pipeline_name, str):

        raise ValueError(
            "Pipeline name must be a string"
        )

    pipeline_name = pipeline_name.strip()

    if not pipeline_name:

        raise ValueError(
            "Pipeline name cannot be empty"
        )

    if pipeline_name.upper() == "ALL":

        pipeline_name = "ALL"

    return registration_mode, pipeline_name


# ======================================================
# BUILD REGISTERED CONFIGURATION PATHS
# ======================================================

def build_registered_config_paths(
    environment_config,
    pipeline_config,
    config_hash
):

    pipeline_name = pipeline_config[
        "pipeline"
    ][
        "name"
    ]

    registered_directory = Path(
        environment_config[
            "deployment"
        ][
            "registered_config_directory"
        ]
    )

    version_directory = (
        registered_directory
        / pipeline_name
        / config_hash
    )

    return {

        "config_hash": config_hash,

        "version_directory": str(
            version_directory
        ),

        "environment_config_path": str(
            version_directory / "environment.yaml"
        ),

        "pipeline_config_path": str(
            version_directory / "pipeline.yaml"
        )
    }


# ======================================================
# BUILD REGISTRATION EVENT
# ======================================================

def build_registration_event(
    registration_run_id,
    pipeline_name,
    config_file,
    job_id,
    action,
    old_config_hash,
    new_config_hash,
    status,
    start_time,
    error_message=None
):

    end_time = utc_now()

    return {

        "registration_run_id": registration_run_id,

        "pipeline_name": pipeline_name,

        "config_file": config_file,

        "job_id": job_id,

        "action": action,

        "old_config_hash": old_config_hash,

        "new_config_hash": new_config_hash,

        "status": status,

        "start_time": start_time,

        "end_time": end_time,

        "duration_seconds": (
            end_time - start_time
        ).total_seconds(),

        "error_message": error_message
    }


# ======================================================
# SAVE REGISTRATION EVENT
# ======================================================

def save_registration_event(
    spark,
    environment_config,
    registration_mode,
    results,
    event
):

    if registration_mode == "APPLY":

        log_registration_event(
            spark,
            environment_config,
            event
        )

    results.append(event)


# ======================================================
# FIND EXISTING MANAGED JOB
# ======================================================

def find_existing_job(
    job_manager,
    existing_registration,
    pipeline_name,
    environment
):

    existing_job = None

    if existing_registration:

        registered_job_id = (
            existing_registration.get("job_id")
        )

        if registered_job_id is not None:

            existing_job = job_manager.get_job(
                int(registered_job_id)
            )

    if existing_job is None:

        existing_job = (
            job_manager.find_managed_job(
                pipeline_name,
                environment
            )
        )

    if existing_job is not None:

        job_manager.validate_job_ownership(
            existing_job,
            pipeline_name,
            environment
        )

    return existing_job


# ======================================================
# DETERMINE REGISTRATION ACTION
# ======================================================

def determine_registration_action(
    job_manager,
    existing_job,
    existing_registration,
    desired_job_definition,
    config_hash,
    pipeline_enabled
):

    if existing_job is None:

        if pipeline_enabled:

            return "CREATE"

        return "DISABLED"

    previous_hash = None

    if existing_registration:

        previous_hash = (
            existing_registration.get("config_hash")
        )

    same_config = (
        previous_hash == config_hash
    )

    same_job_definition = (
        job_manager.configuration_matches(
            existing_job,
            desired_job_definition
        )
    )

    if not pipeline_enabled:

        if same_config and same_job_definition:

            return "SKIP"

        return "DISABLE"

    if same_config and same_job_definition:

        return "SKIP"

    return "UPDATE"


# ======================================================
# DISCOVER PIPELINE CONFIGURATIONS
# ======================================================

def discover_selected_configurations(
    config_directory,
    requested_pipeline_name
):

    config_files = discover_pipeline_configs(
        config_directory
    )

    selected_configs = []

    discovery_errors = []

    discovered_pipeline_names = []

    register_all = (
        requested_pipeline_name == "ALL"
    )

    for config_file in config_files:

        config_file = Path(config_file)

        try:

            raw_config = load_yaml(
                config_file
            )

            pipeline_section = raw_config.get(
                "pipeline"
            )

            if not isinstance(
                pipeline_section,
                dict
            ):

                raise ValueError(
                    "Missing or invalid pipeline section"
                )

            configured_pipeline_name = (
                pipeline_section.get("name")
            )

            if (
                not isinstance(
                    configured_pipeline_name,
                    str
                )
                or not configured_pipeline_name.strip()
            ):

                raise ValueError(
                    "Missing or invalid pipeline.name"
                )

            discovered_pipeline_names.append(
                configured_pipeline_name
            )

            if (
                register_all
                or configured_pipeline_name
                == requested_pipeline_name
            ):

                selected_configs.append({

                    "config_file": config_file,

                    "pipeline_name":
                        configured_pipeline_name
                })

            else:

                logger.info(
                    "Ignoring unselected pipeline: %s",
                    configured_pipeline_name
                )

        except Exception as error:

            discovery_errors.append({

                "config_file": config_file,

                "error_message": str(error)
            })

            logger.warning(
                "Unable to identify pipeline in %s: %s",
                config_file.name,
                str(error)
            )

    return {

        "config_files": config_files,

        "selected_configs": selected_configs,

        "discovery_errors": discovery_errors,

        "discovered_pipeline_names":
            discovered_pipeline_names
    }


# ======================================================
# MAIN REGISTRATION CONTROLLER
# ======================================================

def register_pipelines(
    spark,
    config_directory,
    registration_mode="PLAN",
    job_manager=None,
    pipeline_name="ALL"
):

    # ==================================================
    # STEP 1: VALIDATE INPUT PARAMETERS
    # ==================================================

    registration_mode, requested_pipeline_name = (
        validate_registration_parameters(
            registration_mode,
            pipeline_name
        )
    )

    register_all = (
        requested_pipeline_name == "ALL"
    )

    registration_scope = (
        "ALL"
        if register_all
        else "SINGLE"
    )

    registration_run_id = str(
        uuid.uuid4()
    )

    registration_start_time = utc_now()

    config_directory = Path(
        config_directory
    ).resolve()

    results = []

    discovery_failed = False

    valid_configurations = []

    logger.info(
        "Registration run ID: %s",
        registration_run_id
    )

    logger.info(
        "Registration mode: %s",
        registration_mode
    )

    logger.info(
        "Registration scope: %s",
        registration_scope
    )

    logger.info(
        "Requested pipeline: %s",
        requested_pipeline_name
    )


    # ==================================================
    # STEP 2: LOAD ENVIRONMENT CONFIGURATION
    # ==================================================

    environment_path = (
        config_directory / "environment.yaml"
    )

    environment_config = load_yaml(
        environment_path
    )

    environment = environment_config[
        "environment"
    ]

    registry_table = environment_config[
        "deployment"
    ][
        "registry_table"
    ]

    logger.info(
        "Environment: %s",
        environment
    )

    logger.info(
        "Registry table: %s",
        registry_table
    )


    # ==================================================
    # STEP 3: INITIALIZE JOB MANAGER
    # ==================================================

    if job_manager is None:

        job_manager = JobManager()


    # ==================================================
    # STEP 4: INITIALIZE REGISTRY TABLES
    # ==================================================

    if registration_mode == "APPLY":

        initialize_registry_tables(
            spark,
            environment_config
        )

        logger.info(
            "Registry tables initialized"
        )


    # ==================================================
    # STEP 5: READ EXISTING PIPELINE REGISTRY
    # ==================================================

    registered_pipelines = []

    if spark.catalog.tableExists(
        registry_table
    ):

        registered_pipelines = (
            get_all_registered_pipelines(
                spark,
                environment_config
            )
        )

    registry_by_name = {

        registration["pipeline_name"]:
            registration

        for registration in registered_pipelines
    }

    logger.info(
        "Existing registered pipelines: %s",
        len(registry_by_name)
    )


    # ==================================================
    # STEP 6: DISCOVER AND SELECT CONFIGURATIONS
    # ==================================================

    discovery_result = (
        discover_selected_configurations(
            config_directory,
            requested_pipeline_name
        )
    )

    config_files = discovery_result[
        "config_files"
    ]

    selected_configs = discovery_result[
        "selected_configs"
    ]

    discovery_errors = discovery_result[
        "discovery_errors"
    ]

    discovered_pipeline_names = discovery_result[
        "discovered_pipeline_names"
    ]

    discovered_names = set(
        discovered_pipeline_names
    )

    existing_config_filenames = {

        Path(config_file).name

        for config_file in config_files
    }

    logger.info(
        "Total configuration files discovered: %s",
        len(config_files)
    )

    logger.info(
        "Configurations selected for registration: %s",
        len(selected_configs)
    )


    # ==================================================
    # STEP 7: HANDLE CONFIGURATION DISCOVERY ERRORS
    # ==================================================

    if discovery_errors:

        discovery_failed = True

        if register_all:

            for discovery_error in discovery_errors:

                event = build_registration_event(

                    registration_run_id=
                        registration_run_id,

                    pipeline_name=None,

                    config_file=discovery_error[
                        "config_file"
                    ].name,

                    job_id=None,

                    action="VALIDATE",

                    old_config_hash=None,

                    new_config_hash=None,

                    status="FAILED",

                    start_time=utc_now(),

                    error_message=discovery_error[
                        "error_message"
                    ]
                )

                save_registration_event(
                    spark,
                    environment_config,
                    registration_mode,
                    results,
                    event
                )

        else:

            # In SINGLE mode, do not modify or log
            # registration failures against unrelated
            # pipelines.
            #
            # However, malformed YAML can prevent us
            # from identifying the requested pipeline.

            logger.warning(
                "%s configuration files could not "
                "be identified during discovery",
                len(discovery_errors)
            )


    # ==================================================
    # STEP 8: VALIDATE REQUESTED PIPELINE EXISTS
    # ==================================================

    if not register_all and not selected_configs:

        error_message = (
            f"Requested pipeline not found: "
            f"{requested_pipeline_name}"
        )

        if discovery_errors:

            error_message += (
                ". One or more YAML files could not "
                "be parsed. Check discovery warnings."
            )

        event = build_registration_event(

            registration_run_id=
                registration_run_id,

            pipeline_name=requested_pipeline_name,

            config_file=(
                f"REQUEST:{requested_pipeline_name}"
            ),

            job_id=None,

            action="VALIDATE",

            old_config_hash=None,

            new_config_hash=None,

            status="FAILED",

            start_time=utc_now(),

            error_message=error_message
        )

        save_registration_event(
            spark,
            environment_config,
            registration_mode,
            results,
            event
        )

        logger.error(
            error_message
        )


    # ==================================================
    # STEP 9: IDENTIFY DUPLICATE PIPELINE NAMES
    # ==================================================

    pipeline_name_counts = Counter(
        discovered_pipeline_names
    )

    duplicate_names = {

        name

        for name, count
        in pipeline_name_counts.items()

        if count > 1
    }

    if duplicate_names:

        logger.warning(
            "Duplicate pipeline names discovered: %s",
            sorted(duplicate_names)
        )


    # ==================================================
    # STEP 10: LOAD AND VALIDATE SELECTED CONFIGURATIONS
    # ==================================================

    for selected_config in selected_configs:

        config_start_time = utc_now()

        config_file = selected_config[
            "config_file"
        ]

        selected_pipeline_name = selected_config[
            "pipeline_name"
        ]

        try:

            if selected_pipeline_name in duplicate_names:

                raise ValueError(
                    f"Duplicate pipeline name: "
                    f"{selected_pipeline_name}"
                )

            runtime_config = load_config(

                environment_path=environment_path,

                pipeline_path=config_file
            )

            loaded_environment = runtime_config[
                "environment"
            ]

            pipeline_config = runtime_config[
                "pipeline"
            ]

            if loaded_environment != environment_config:

                raise RuntimeError(
                    "Environment configuration changed "
                    "during registration"
                )

            actual_pipeline_name = pipeline_config[
                "pipeline"
            ][
                "name"
            ]

            if (
                actual_pipeline_name
                != selected_pipeline_name
            ):

                raise RuntimeError(
                    "Pipeline name changed during "
                    "configuration discovery"
                )

            validate_job_config(
                pipeline_config
            )

            valid_configurations.append({

                "config_file": config_file,

                "pipeline_name":
                    selected_pipeline_name,

                "pipeline_config":
                    pipeline_config
            })

            logger.info(
                "Configuration validated: %s",
                selected_pipeline_name
            )

        except Exception as error:

            discovery_failed = True

            existing_registration = (
                registry_by_name.get(
                    selected_pipeline_name
                )
            )

            event = build_registration_event(

                registration_run_id=
                    registration_run_id,

                pipeline_name=
                    selected_pipeline_name,

                config_file=config_file.name,

                job_id=(
                    existing_registration.get("job_id")
                    if existing_registration
                    else None
                ),

                action="VALIDATE",

                old_config_hash=(
                    existing_registration.get(
                        "config_hash"
                    )
                    if existing_registration
                    else None
                ),

                new_config_hash=None,

                status="FAILED",

                start_time=config_start_time,

                error_message=str(error)
            )

            save_registration_event(
                spark,
                environment_config,
                registration_mode,
                results,
                event
            )

            logger.exception(
                "Configuration validation failed: %s",
                config_file.name
            )


    # ==================================================
    # STEP 11: REGISTER SELECTED PIPELINES
    # ==================================================

    for configuration in valid_configurations:

        pipeline_start_time = utc_now()

        config_file = configuration[
            "config_file"
        ]

        selected_pipeline_name = configuration[
            "pipeline_name"
        ]

        pipeline_config = configuration[
            "pipeline_config"
        ]

        existing_registration = (
            registry_by_name.get(
                selected_pipeline_name
            )
        )

        old_config_hash = None

        new_config_hash = None

        job_id = None

        action = "REGISTER"

        if existing_registration:

            old_config_hash = (
                existing_registration.get(
                    "config_hash"
                )
            )

            job_id = existing_registration.get(
                "job_id"
            )

        try:

            logger.info(
                "Processing pipeline: %s",
                selected_pipeline_name
            )

            # ------------------------------------------
            # Generate configuration hash
            # ------------------------------------------

            new_config_hash = generate_config_hash(

                environment_config,

                pipeline_config
            )

            pipeline_enabled = (
                is_pipeline_enabled(
                    pipeline_config
                )
            )

            job_name = get_job_name(

                environment_config,

                pipeline_config
            )

            # ------------------------------------------
            # Find existing Job
            # ------------------------------------------

            existing_job = find_existing_job(

                job_manager,

                existing_registration,

                selected_pipeline_name,

                environment
            )

            if existing_job is not None:

                job_id = int(
                    existing_job.job_id
                )

            else:

                job_id = None

            # ------------------------------------------
            # Build prospective registered paths
            # ------------------------------------------

            registered_config = (
                build_registered_config_paths(

                    environment_config,

                    pipeline_config,

                    new_config_hash
                )
            )

            # ------------------------------------------
            # Build desired Job definition
            # ------------------------------------------

            desired_job_definition = (
                build_job_definition(

                    environment_config,

                    pipeline_config,

                    registered_config
                )
            )

            # ------------------------------------------
            # Determine registration action
            # ------------------------------------------

            action = determine_registration_action(

                job_manager,

                existing_job,

                existing_registration,

                desired_job_definition,

                new_config_hash,

                pipeline_enabled
            )

            logger.info(
                "Pipeline: %s | Action: %s",
                selected_pipeline_name,
                action
            )

            # ------------------------------------------
            # PLAN MODE
            # ------------------------------------------

            if registration_mode == "PLAN":

                event = build_registration_event(

                    registration_run_id=
                        registration_run_id,

                    pipeline_name=
                        selected_pipeline_name,

                    config_file=config_file.name,

                    job_id=job_id,

                    action=action,

                    old_config_hash=old_config_hash,

                    new_config_hash=new_config_hash,

                    status="PLANNED",

                    start_time=pipeline_start_time
                )

                save_registration_event(

                    spark,

                    environment_config,

                    registration_mode,

                    results,

                    event
                )

                continue

            # ------------------------------------------
            # APPLY MODE: PUBLISH CONFIGURATION
            # ------------------------------------------

            registered_config = (
                publish_registered_config(

                    environment_config,

                    pipeline_config,

                    new_config_hash
                )
            )

            desired_job_definition = (
                build_job_definition(

                    environment_config,

                    pipeline_config,

                    registered_config
                )
            )

            # ------------------------------------------
            # CREATE JOB
            # ------------------------------------------

            if action == "CREATE":

                job_id = job_manager.create_job(
                    desired_job_definition
                )

                logger.info(
                    "Created Job: %s | Job ID: %s",
                    job_name,
                    job_id
                )

            # ------------------------------------------
            # UPDATE OR DISABLE EXISTING JOB
            # ------------------------------------------

            elif action in ["UPDATE", "DISABLE"]:

                job_manager.update_job(

                    job_id,

                    desired_job_definition
                )

                logger.info(
                    "Updated Job: %s | Job ID: %s",
                    job_name,
                    job_id
                )

            # ------------------------------------------
            # SKIP UNCHANGED JOB
            # ------------------------------------------

            elif action == "SKIP":

                logger.info(
                    "No Job changes required: %s",
                    selected_pipeline_name
                )

            # ------------------------------------------
            # DISABLED PIPELINE WITHOUT EXISTING JOB
            # ------------------------------------------

            elif action == "DISABLED":

                job_id = None

                logger.info(
                    "Pipeline disabled. Job not created: %s",
                    selected_pipeline_name
                )

            else:

                raise RuntimeError(
                    f"Unsupported registration action: "
                    f"{action}"
                )

            # ------------------------------------------
            # DETERMINE CONFIGURATION VERSION
            # ------------------------------------------

            previous_version = 0

            if existing_registration:

                previous_version = int(
                    existing_registration.get(
                        "config_version"
                    ) or 0
                )

            if old_config_hash != new_config_hash:

                config_version = (
                    previous_version + 1
                )

            else:

                config_version = max(
                    previous_version,
                    1
                )

            # ------------------------------------------
            # DETERMINE REGISTRATION TIMESTAMPS
            # ------------------------------------------

            current_time = utc_now()

            registered_at = current_time

            last_refreshed_at = current_time

            if existing_registration:

                registered_at = (

                    existing_registration.get(
                        "registered_at"
                    )

                    or current_time
                )

                if action == "SKIP":

                    last_refreshed_at = (

                        existing_registration.get(
                            "last_refreshed_at"
                        )

                        or current_time
                    )

            # ------------------------------------------
            # BUILD REGISTRY RECORD
            # ------------------------------------------

            registration_record = {

                "pipeline_name":
                    selected_pipeline_name,

                "config_file":
                    config_file.name,

                "config_path":
                    str(config_file),

                "config_hash":
                    new_config_hash,

                "config_version":
                    config_version,

                "job_id":
                    job_id,

                "job_name":
                    job_name,

                "notebook_path":
                    get_notebook_path(
                        environment_config[
                            "deployment"
                        ][
                            "execution_notebook"
                        ]
                    ),

                "registered_environment_path":
                    registered_config[
                        "environment_config_path"
                    ],

                "registered_pipeline_path":
                    registered_config[
                        "pipeline_config_path"
                    ],

                "enabled":
                    pipeline_enabled,

                "registration_status": (
                    "REGISTERED"
                    if pipeline_enabled
                    else "DISABLED"
                ),

                "registered_at":
                    registered_at,

                "last_refreshed_at":
                    last_refreshed_at,

                "error_message":
                    None
            }

            # ------------------------------------------
            # SAVE PIPELINE REGISTRY
            # ------------------------------------------

            save_pipeline_registration(

                spark,

                environment_config,

                registration_record
            )

            registry_by_name[
                selected_pipeline_name
            ] = registration_record

            # ------------------------------------------
            # SAVE SUCCESSFUL REGISTRATION EVENT
            # ------------------------------------------

            event = build_registration_event(

                registration_run_id=
                    registration_run_id,

                pipeline_name=
                    selected_pipeline_name,

                config_file=config_file.name,

                job_id=job_id,

                action=action,

                old_config_hash=old_config_hash,

                new_config_hash=new_config_hash,

                status="SUCCESS",

                start_time=pipeline_start_time
            )

            save_registration_event(

                spark,

                environment_config,

                registration_mode,

                results,

                event
            )

            logger.info(
                "Registration completed: %s",
                selected_pipeline_name
            )

        except Exception as error:

            logger.exception(
                "Pipeline registration failed: %s",
                selected_pipeline_name
            )

            # Preserve the previous registered hash
            # and configuration paths on failure.

            if (
                registration_mode == "APPLY"
                and existing_registration
            ):

                try:

                    failed_registration = dict(
                        existing_registration
                    )

                    failed_registration[
                        "registration_status"
                    ] = "FAILED"

                    failed_registration[
                        "error_message"
                    ] = str(error)

                    save_pipeline_registration(

                        spark,

                        environment_config,

                        failed_registration
                    )

                except Exception:

                    logger.exception(
                        "Unable to update failed "
                        "registration status"
                    )

            event = build_registration_event(

                registration_run_id=
                    registration_run_id,

                pipeline_name=
                    selected_pipeline_name,

                config_file=config_file.name,

                job_id=job_id,

                action=action,

                old_config_hash=old_config_hash,

                new_config_hash=new_config_hash,

                status="FAILED",

                start_time=pipeline_start_time,

                error_message=str(error)
            )

            save_registration_event(

                spark,

                environment_config,

                registration_mode,

                results,

                event
            )


    # ==================================================
    # STEP 12: HANDLE MISSING CONFIGURATIONS
    # ==================================================
    #
    # IMPORTANT:
    #
    # Missing configuration reconciliation must only
    # execute when pipeline_name = ALL.
    #
    # Individual registration must never disable
    # unrelated pipelines.
    # ==================================================

    if not register_all:

        logger.info(
            "Missing configuration detection skipped. "
            "Registration scope is SINGLE."
        )

    elif discovery_failed or duplicate_names:

        logger.warning(
            "Missing configuration detection skipped "
            "because configuration discovery or "
            "validation was incomplete"
        )

    else:

        for registered_pipeline in registered_pipelines:

            missing_start_time = utc_now()

            registered_pipeline_name = (
                registered_pipeline["pipeline_name"]
            )

            registered_config_file = (
                registered_pipeline["config_file"]
            )

            if registered_pipeline_name in discovered_names:

                continue

            if (
                registered_config_file
                in existing_config_filenames
            ):

                continue

            if (
                registered_pipeline.get(
                    "registration_status"
                )
                == "CONFIG_MISSING"
            ):

                continue

            job_id = registered_pipeline.get(
                "job_id"
            )

            old_config_hash = (
                registered_pipeline.get(
                    "config_hash"
                )
            )

            try:

                logger.warning(
                    "Configuration missing: %s",
                    registered_pipeline_name
                )

                if registration_mode == "APPLY":

                    if job_id is not None:

                        existing_job = (
                            job_manager.get_job(
                                int(job_id)
                            )
                        )

                        if existing_job is not None:

                            job_manager.validate_job_ownership(

                                existing_job,

                                registered_pipeline_name,

                                environment
                            )

                            job_manager.pause_job(
                                int(job_id)
                            )

                    missing_registration = dict(
                        registered_pipeline
                    )

                    missing_registration[
                        "enabled"
                    ] = False

                    missing_registration[
                        "registration_status"
                    ] = "CONFIG_MISSING"

                    missing_registration[
                        "error_message"
                    ] = (
                        "Pipeline configuration removed "
                        "from workspace config directory"
                    )

                    missing_registration[
                        "last_refreshed_at"
                    ] = utc_now()

                    save_pipeline_registration(

                        spark,

                        environment_config,

                        missing_registration
                    )

                event = build_registration_event(

                    registration_run_id=
                        registration_run_id,

                    pipeline_name=
                        registered_pipeline_name,

                    config_file=
                        registered_config_file,

                    job_id=job_id,

                    action="PAUSE_MISSING",

                    old_config_hash=old_config_hash,

                    new_config_hash=None,

                    status=(
                        "PLANNED"
                        if registration_mode == "PLAN"
                        else "SUCCESS"
                    ),

                    start_time=missing_start_time
                )

                save_registration_event(

                    spark,

                    environment_config,

                    registration_mode,

                    results,

                    event
                )

            except Exception as error:

                logger.exception(
                    "Unable to reconcile missing "
                    "configuration: %s",
                    registered_pipeline_name
                )

                event = build_registration_event(

                    registration_run_id=
                        registration_run_id,

                    pipeline_name=
                        registered_pipeline_name,

                    config_file=
                        registered_config_file,

                    job_id=job_id,

                    action="PAUSE_MISSING",

                    old_config_hash=old_config_hash,

                    new_config_hash=None,

                    status="FAILED",

                    start_time=missing_start_time,

                    error_message=str(error)
                )

                save_registration_event(

                    spark,

                    environment_config,

                    registration_mode,

                    results,

                    event
                )


    # ==================================================
    # STEP 13: CALCULATE REGISTRATION SUMMARY
    # ==================================================

    successful_results = [

        result

        for result in results

        if result["status"] in [
            "SUCCESS",
            "PLANNED"
        ]
    ]

    action_counts = Counter(

        result["action"]

        for result in successful_results
    )

    failed_count = sum(

        1

        for result in results

        if result["status"] == "FAILED"
    )

    if failed_count == 0:

        overall_status = "SUCCESS"

    elif successful_results:

        overall_status = "PARTIAL_SUCCESS"

    else:

        overall_status = "FAILED"

    registration_end_time = utc_now()

    registration_result = {

        "registration_run_id":
            registration_run_id,

        "registration_mode":
            registration_mode,

        "registration_scope":
            registration_scope,

        "requested_pipeline_name":
            requested_pipeline_name,

        "environment":
            environment,

        "status":
            overall_status,

        "configurations_discovered":
            len(config_files),

        "configurations_selected":
            len(selected_configs),

        "configurations_validated":
            len(valid_configurations),

        "configurations_ignored": (
            len(config_files)
            - len(selected_configs)
        ),

        "discovery_error_count":
            len(discovery_errors),

        "create_count":
            action_counts.get("CREATE", 0),

        "update_count":
            action_counts.get("UPDATE", 0),

        "skip_count":
            action_counts.get("SKIP", 0),

        "disabled_count": (
            action_counts.get("DISABLE", 0)
            + action_counts.get("DISABLED", 0)
        ),

        "missing_count":
            action_counts.get("PAUSE_MISSING", 0),

        "failed_count":
            failed_count,

        "start_time":
            registration_start_time,

        "end_time":
            registration_end_time,

        "duration_seconds": (
            registration_end_time
            - registration_start_time
        ).total_seconds(),

        "results":
            results
    }

    logger.info(
        "Registration completed | "
        "Scope: %s | "
        "Pipeline: %s | "
        "Status: %s",
        registration_scope,
        requested_pipeline_name,
        overall_status
    )

    return registration_result