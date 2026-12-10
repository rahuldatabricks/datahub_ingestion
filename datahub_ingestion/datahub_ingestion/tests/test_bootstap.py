# Databricks notebook source
import sys
import importlib

from pathlib import Path


# Discover project root dynamically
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
        f"Project root not found from: {current_directory}"
    )

sys.path.insert(0, str(project_root))

importlib.invalidate_caches()


# Import centralized configuration
from bootstrap import (
    PROJECT_ROOT,
    CONFIG_DIRECTORY,
    FRAMEWORK_DIRECTORY,
    NOTEBOOK_DIRECTORY,
    ENVIRONMENT_CONFIG_PATH,
    initialize_project,
    print_project_info,
    get_notebook_path
)

initialize_project()

print_project_info()


# Verify framework imports
from framework.config_discovery import (
    discover_pipeline_configs
)

config_files = discover_pipeline_configs(
    CONFIG_DIRECTORY
)

print("\nDiscovered configurations:")

for config_file in config_files:
    print(file.name if False else config_file.name)

print("\nExecution notebook:")

print(
    get_notebook_path("run_bronze_pipeline")
)

print("\nALL BOOTSTRAP TESTS PASSED")