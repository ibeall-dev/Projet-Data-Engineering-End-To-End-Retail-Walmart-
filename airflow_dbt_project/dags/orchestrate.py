from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
import time
import pendulum


@dag(dag_id="orchestrate", 
     schedule= "0 11 * * *",  
     catchup=False,
     start_date= pendulum.datetime(year=2026, month=12, day=17, tz="UTC"),)

def orchestrate():

    @task
    def ingest_cdc():
        ws = WorkspaceClient(
        host = "https://dbc-20ac565c-aae0.cloud.databricks.com",
        token = "dapi***"
        )

        job_trigger = ws.jobs.run_now(
            job_id = 558292985895904)

        while True:
            job_run = ws.jobs.get_run(run_id=job_trigger.run_id)
            if job_run.state.life_cycle_state in [RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED, RunLifeCycleState.INTERNAL_ERROR]:
                if job_run.state.result_state == RunResultState.SUCCESS:
                    print("Job completed successfully.")
                    break
                else:
                    raise Exception(f"Job failed with result state: {job_run.state.result_state}")

            time.sleep(5)  # Wait for 5 seconds before checking the job status again

        return "CDC ingestion completed successfully."
        

    source_freshness = BashOperator(
        task_id="source_freshness",
        bash_command="dbt source freshness",
        cwd="/opt/airflow/walmart"
    )

    silver_technical = BashOperator(
        task_id="silver_technical",
        bash_command="dbt run --select silver_t",
        cwd="/opt/airflow/walmart"
    )

    silver_technical_tests = BashOperator(
        task_id="silver_technical_tests",
        bash_command="dbt test --select silver_t",
        cwd="/opt/airflow/walmart"
    )

    silver_business_tests = BashOperator(
        task_id="silver_business_tests",
        bash_command="dbt test --select silver_b",
        cwd="/opt/airflow/walmart"
    )

    gold_ephemeral = BashOperator(
        task_id="gold_ephemeral",
        bash_command="dbt run --select gold/ephemeral",
        cwd="/opt/airflow/walmart"
    )

    gold_dimensions = BashOperator(
        task_id="gold_dimensions",
        bash_command="dbt snapshot",
        cwd="/opt/airflow/walmart"
    )

    gold_fact = BashOperator(
        task_id="gold_fact",
        bash_command="dbt run --select gold/fact",
        cwd="/opt/airflow/walmart"
    )

    ingest_cdc() >> source_freshness >> silver_technical >> silver_technical_tests >> silver_business_tests >> gold_ephemeral >> gold_dimensions >> gold_fact

orchestrate_dag = orchestrate()