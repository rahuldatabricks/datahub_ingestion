# Databricks notebook source
from databricks.sdk import WorkspaceClient


print("=" * 80)
print("DATABRICKS SDK CONNECTION TEST")
print("=" * 80)


try:

    # ==================================================
    # STEP 1: INITIALIZE WORKSPACE CLIENT
    # ==================================================

    workspace = WorkspaceClient()

    print("PASS | Workspace client initialized")


    # ==================================================
    # STEP 2: VERIFY AUTHENTICATION
    # ==================================================

    current_user = workspace.current_user.me()

    print("PASS | Authentication successful")

    print("Authenticated User:", current_user.user_name)

    print("Workspace Host:", workspace.config.host)


    # ==================================================
    # STEP 3: LIST EXISTING LAKEFLOW JOBS
    # ==================================================

    jobs = list(
        workspace.jobs.list()
    )

    print("PASS | Lakeflow Jobs API accessible")

    print("Total Jobs:", len(jobs))


    # ==================================================
    # STEP 4: DISPLAY EXISTING JOBS
    # ==================================================

    print()

    print("=" * 100)
    print("EXISTING LAKEFLOW JOBS")
    print("=" * 100)

    print(
        f"{'JOB ID':<25}"
        f"{'JOB NAME':<50}"
    )

    print("-" * 100)

    for job in jobs:

        print(
            f"{str(job.job_id):<25}"
            f"{job.settings.name:<50}"
        )

    if not jobs:

        print("No existing Jobs found")


    # ==================================================
    # STEP 5: VERIFY EXISTING CUSTOMER JOB
    # ==================================================

    customer_jobs = [

        job

        for job in jobs

        if job.settings.name == "datahub_customer_ingestion"
    ]

    print()

    print("=" * 100)
    print("CUSTOMER JOB VERIFICATION")
    print("=" * 100)

    if customer_jobs:

        for customer_job in customer_jobs:

            job_details = workspace.jobs.get(
                customer_job.job_id
            )

            print("Job ID:", job_details.job_id)

            print("Job Name:", job_details.settings.name)

            print("Existing Tags:", job_details.settings.tags)

            print("-" * 100)

        if len(customer_jobs) > 1:

            print("WARNING | Multiple customer Jobs found")

    else:

        print("Customer Job does not exist")

        print("Registration controller can create a new Job")


    # ==================================================
    # STEP 6: FINAL SUMMARY
    # ==================================================

    print()

    print("=" * 80)
    print("TEST EXECUTION SUMMARY")
    print("=" * 80)

    print("Workspace Client : PASS")
    print("Authentication   : PASS")
    print("Jobs API Access  : PASS")
    print("Overall Status   : SUCCESS")

    print("=" * 80)

    print("DATABRICKS SDK CONNECTION SUCCESSFUL")


except Exception as error:

    print()

    print("=" * 80)
    print("DATABRICKS SDK CONNECTION FAILED")
    print("=" * 80)

    print("Error Type:", type(error).__name__)

    print("Error Message:", str(error))

    raise