from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="beginner_hello",
    description="The smallest DAG for baseline continuity",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["beginner", "day30-baseline"],
) as dag:
    print_date = BashOperator(
        task_id="print_date",
        bash_command="date",
    )

    say_hello = BashOperator(
        task_id="say_hello",
        bash_command='echo "Hello Airflow. Run date is {{ ds }}"',
    )

    done = BashOperator(
        task_id="done",
        bash_command="echo 'Pipeline finished'",
    )

    print_date >> say_hello >> done
