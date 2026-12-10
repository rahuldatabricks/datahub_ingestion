'''
Communicate with Databricks Jobs API using the Databricks SDK.
'''

import logging

from databricks.sdk import WorkspaceClient

from databricks.sdk.errors import NotFound

from databricks.sdk.service.jobs import (
    JobSettings
)

logger = logging.getLogger(__name__)


class JobManager:

    def __init__(self, workspace_client=None):

        self.workspace = (
            workspace_client
            or WorkspaceClient()
        )


    def get_job(self, job_id):

        if job_id is None:
            return None

        try:

            return self.workspace.jobs.get(
                job_id=int(job_id)
            )

        except NotFound:

            logger.warning(
                "Job does not exist: %s",
                job_id
            )

            return None


    def find_managed_job(
        self,
        pipeline_name,
        environment
    ):

        matching_jobs = []

        for job in self.workspace.jobs.list():

            settings = job.settings

            if settings is None:
                continue

            tags = settings.tags or {}

            if (
                tags.get("managed_by")
                == "datahub_controller"

                and tags.get("pipeline_name")
                == pipeline_name

                and tags.get("environment")
                == environment
            ):

                matching_jobs.append(job)

        if len(matching_jobs) > 1:

            raise RuntimeError(
                f"Multiple managed Jobs found: {pipeline_name}"
            )

        if matching_jobs:

            return self.get_job(
                matching_jobs[0].job_id
            )

        return None


    def validate_job_ownership(
        self,
        job,
        pipeline_name,
        environment
    ):

        tags = job.settings.tags or {}

        if (
            tags.get("managed_by")
            != "datahub_controller"

            or tags.get("pipeline_name")
            != pipeline_name

            or tags.get("environment")
            != environment
        ):

            raise RuntimeError(
                f"Job is not owned by this controller: {job.job_id}"
            )


    def create_job(self, job_definition):

        settings = JobSettings.from_dict(
            job_definition
        )

        response = self.workspace.jobs.create(
            name=settings.name,
            tasks=settings.tasks,
            tags=settings.tags,
            schedule=settings.schedule,
            max_concurrent_runs=settings.max_concurrent_runs
        )

        logger.info(
            "Lakeflow Job created: %s | Job ID: %s",
            settings.name,
            response.job_id
        )

        return response.job_id


    def update_job(
        self,
        job_id,
        job_definition
    ):

        settings = JobSettings.from_dict(
            job_definition
        )

        self.workspace.jobs.reset(
            job_id=int(job_id),
            new_settings=settings
        )

        logger.info(
            "Lakeflow Job refreshed: %s",
            job_id
        )

        return int(job_id)


    def pause_job(self, job_id):

        job = self.get_job(job_id)

        if job is None:
            return

        settings = job.settings

        if settings.schedule is None:
            return

        if settings.schedule.pause_status.value == "PAUSED":
            return

        settings_dict = settings.as_dict()

        settings_dict["schedule"][
            "pause_status"
        ] = "PAUSED"

        self.update_job(
            job_id=job_id,
            job_definition=settings_dict
        )


    def configuration_matches(
        self,
        job,
        desired_definition
    ):

        actual = job.settings.as_dict()

        desired = JobSettings.from_dict(
            desired_definition
        ).as_dict()

        def normalize(settings):

            tasks = []

            for task in settings.get("tasks", []):

                tasks.append({
                    "task_key": task.get("task_key"),
                    "notebook_task": task.get("notebook_task"),
                    "max_retries": task.get("max_retries", 0),
                    "timeout_seconds": task.get(
                        "timeout_seconds",
                        0
                    )
                })

            return {
                "name": settings.get("name"),
                "tags": settings.get("tags", {}),
                "max_concurrent_runs": settings.get(
                    "max_concurrent_runs",
                    1
                ),
                "schedule": settings.get("schedule"),
                "tasks": tasks
            }

        return normalize(actual) == normalize(desired)