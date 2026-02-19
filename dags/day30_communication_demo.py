from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, Variable, get_current_context, task

with DAG(
    dag_id="day30_communication_demo",
    description="XCom, Variables, Params communication demo",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    render_template_as_native_obj=True,
    params={
        "country": Param("KR", type="string", enum=["KR", "US", "JP"]),
        "limit": Param(5, type="integer", minimum=1, maximum=20),
        "channel": Param("console", type="string", enum=["console", "audit"]),
    },
    tags=["day30", "communication", "xcom", "params"],
) as dag:
    @task
    def read_runtime_config(params: dict) -> dict:
        env_name = Variable.get("day30_env_name", default="dev")
        payload = {
            "env": env_name,
            "country": params["country"],
            "limit": params["limit"],
            "channel": params["channel"],
        }
        print(payload)
        return payload

    @task
    def build_message(config: dict) -> str:
        return (
            f"env={config['env']} "
            f"country={config['country']} "
            f"limit={config['limit']} "
            f"channel={config['channel']}"
        )

    @task
    def explicit_pull_example() -> str:
        context = get_current_context()
        ti = context["ti"]
        pulled = ti.xcom_pull(task_ids="build_message")
        print(f"Pulled from XCom: {pulled}")
        return pulled

    print_message = BashOperator(
        task_id="print_message",
        bash_command='echo "Bash sees: {{ ti.xcom_pull(task_ids=\"explicit_pull_example\") }}"',
    )

    runtime_config = read_runtime_config()
    built_message = build_message(runtime_config)
    pulled_message = explicit_pull_example()

    runtime_config >> built_message >> pulled_message >> print_message
