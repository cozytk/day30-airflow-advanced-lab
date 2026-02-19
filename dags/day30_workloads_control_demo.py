from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
from airflow.sdk import DAG, Param

with DAG(
    dag_id="day30_workloads_control_demo",
    description="Runtime control demo for retries and execution timeout",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    params={
        "sleep_seconds": Param(5, type="integer", minimum=1, maximum=60),
    },
    tags=["day30", "workloads", "runtime-control"],
) as dag:
    start = EmptyOperator(task_id="start")

    retry_demo = BashOperator(
        task_id="retry_demo",
        bash_command=(
            'echo "try_number={{ ti.try_number }}"; '
            'if [ "{{ ti.try_number }}" = "1" ]; then '
            'echo "Fail on first attempt for retry demo"; '
            "exit 1; "
            "fi; "
            'echo "Succeeded after retry"'
        ),
        retries=2,
        retry_delay=timedelta(seconds=15),
        execution_timeout=timedelta(minutes=2),
    )

    wait_short_window = TimeDeltaSensor(
        task_id="wait_short_window",
        delta=timedelta(seconds=5),
        mode="reschedule",
        timeout=120,
    )

    timeout_demo = BashOperator(
        task_id="timeout_demo",
        bash_command=(
            'echo "sleep_seconds={{ params.sleep_seconds }}"; '
            "sleep {{ params.sleep_seconds }}; "
            'echo "Finished sleep"'
        ),
        execution_timeout=timedelta(seconds=15),
        retries=0,
    )

    done = EmptyOperator(task_id="done")

    start >> retry_demo >> wait_short_window >> timeout_demo >> done
