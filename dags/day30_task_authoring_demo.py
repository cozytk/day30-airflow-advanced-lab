from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
from airflow.sdk import DAG, task

with DAG(
    dag_id="day30_task_authoring_demo",
    description="Operator + Sensor + TaskFlow mixed authoring demo",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["day30", "authoring", "sensor", "taskflow"],
) as dag:
    start = EmptyOperator(task_id="start")

    wait_10_seconds = TimeDeltaSensor(
        task_id="wait_10_seconds",
        delta=timedelta(seconds=10),
        mode="reschedule",
        timeout=180,
    )

    operator_step = BashOperator(
        task_id="operator_step",
        bash_command='echo "Operator step finished at $(date)"',
        retries=1,
        retry_delay=timedelta(seconds=10),
        execution_timeout=timedelta(minutes=2),
    )

    @task
    def build_payload() -> dict:
        return {
            "course": "day30",
            "message": "taskflow payload ready",
        }

    @task
    def inspect_payload(payload: dict) -> str:
        line = f"{payload['course']}::{payload['message']}"
        print(line)
        return line

    print_payload_from_xcom = BashOperator(
        task_id="print_payload_from_xcom",
        bash_command='echo "XCom payload: {{ ti.xcom_pull(task_ids=\"build_payload\") }}"',
    )

    end = EmptyOperator(task_id="end")

    payload = build_payload()
    inspected = inspect_payload(payload)

    start >> wait_10_seconds >> operator_step
    operator_step >> payload
    payload >> [inspected, print_payload_from_xcom] >> end
