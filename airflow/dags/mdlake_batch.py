"""Batch DAG: bronze, then silver, then gold, then the quality report.

The producer is not a task. It is the feed that fills trades.raw, and it is run by hand or by
a separate replay. This DAG starts from messages already in the topic.

Each task retries twice, one minute apart. A task that still fails is marked failed, and
downstream tasks do not run.
"""

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

DEFAULT_ARGS = {
    "owner": "mdlake",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "depends_on_past": False,
}

# The repo is mounted at /opt/mdlake. Packages were installed into the image, so the tasks
# call the module entry points with that interpreter rather than creating another virtualenv.
PYTHON = "python"
PROJECT = "/opt/mdlake"
ENV = {
    "JAVA_HOME": "/usr/lib/jvm/java-17-openjdk-amd64",
    "KAFKA_BOOTSTRAP_SERVERS": "redpanda:9092",
    "PYTHONPATH": f"{PROJECT}/src",
}


def task(task_id: str, module: str) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PROJECT} && {PYTHON} -m {module}",
        env=ENV,
        append_env=True,
    )


with DAG(
    dag_id="mdlake_batch",
    description="Land Kafka trades in bronze, build silver and gold, then run quality checks.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["mdlake"],
) as dag:
    bronze = task("bronze", "mdlake.bronze")
    silver = task("silver", "mdlake.silver")
    gold = task("gold", "mdlake.gold")
    quality = task("quality", "mdlake.quality")
    bronze >> silver >> gold >> quality
