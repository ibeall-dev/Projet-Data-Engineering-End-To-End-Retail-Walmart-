from databricks.sdk import WorkspaceClient
import time

ws = WorkspaceClient(
    host = "https://dbc-20ac565c-aae0.cloud.databricks.com",
    token = "dapi***"
)

job_trigger = ws.jobs.run_now(
    job_id = 558292985895904)

while True:
    job_run = ws.jobs.get_run(run_id=job_trigger.run_id)
    if job_run.state.life_cycle_state in ["TERMINATED", "SKIPPED", "INTERNAL_ERROR"]:
        if job_run.state.result_state == "SUCCESS":
            print("Job completed successfully.")
            break
        else:
            raise Exception(f"Job failed with result state: {job_run.state.result_state}")

    time.sleep(5)  # Wait for 5 seconds before checking the job status again