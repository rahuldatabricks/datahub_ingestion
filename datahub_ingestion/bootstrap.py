import sys

from pathlib import Path


# ======================================================
# PROJECT DIRECTORIES
# ======================================================

PROJECT_ROOT = Path(__file__).resolve().parent

CONFIG_DIRECTORY = PROJECT_ROOT / "configs"

FRAMEWORK_DIRECTORY = PROJECT_ROOT / "framework"

NOTEBOOK_DIRECTORY = PROJECT_ROOT / "notebooks"

TEST_DIRECTORY = PROJECT_ROOT / "tests"

SETUP_DIRECTORY = PROJECT_ROOT / "setup"

CONTRACT_DIRECTORY = PROJECT_ROOT / "contracts"

INTERFACE_DIRECTORY = PROJECT_ROOT / "interfaces"

JOB_DIRECTORY = PROJECT_ROOT / "jobs"


# ======================================================
# COMMON CONFIGURATION FILES
# ======================================================

ENVIRONMENT_CONFIG_PATH = (
    CONFIG_DIRECTORY / "environment.yaml"
)


# ======================================================
# INITIALIZE PROJECT
# ======================================================

def initialize_project():

    required_directories = [
        CONFIG_DIRECTORY,
        FRAMEWORK_DIRECTORY,
        NOTEBOOK_DIRECTORY
    ]

    for directory in required_directories:

        if not directory.is_dir():

            raise NotADirectoryError(
                f"Required directory not found: {directory}"
            )

    if str(PROJECT_ROOT) not in sys.path:

        sys.path.insert(
            0,
            str(PROJECT_ROOT)
        )

    return PROJECT_ROOT


# ======================================================
# RESOLVE WORKSPACE NOTEBOOK PATH
# ======================================================

def get_notebook_path(notebook_name):

    notebook_path = (
        NOTEBOOK_DIRECTORY / notebook_name
    )

    workspace_path = str(notebook_path)

    if workspace_path.startswith("/Workspace/"):

        workspace_path = workspace_path.removeprefix(
            "/Workspace"
        )

    return workspace_path


# ======================================================
# DISPLAY PROJECT INFORMATION
# ======================================================

def print_project_info():

    print("=" * 70)

    print("DATAHUB PROJECT ENVIRONMENT")

    print("=" * 70)

    print("Project Root        :", PROJECT_ROOT)

    print("Config Directory    :", CONFIG_DIRECTORY)

    print("Framework Directory :", FRAMEWORK_DIRECTORY)

    print("Notebook Directory  :", NOTEBOOK_DIRECTORY)

    print("Test Directory      :", TEST_DIRECTORY)

    print("Environment Config  :", ENVIRONMENT_CONFIG_PATH)

    print("=" * 70)