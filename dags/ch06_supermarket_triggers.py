"""Chapter 6: workflow triggers (sensors, TriggerDagRunOperator, ExternalTaskSensor) in Airflow 3.

Inspired by the supermarket promotion examples (not copied):
https://github.com/BasPH/data-pipelines-with-apache-airflow/tree/master/chapter06

Changes: sensors and TriggerDagRunOperator come from the standard provider,
PythonSensor waits in reschedule mode for data files plus a _SUCCESS marker in a
per-date folder, the metrics DAG reads dag_run.conf, and the report DAG uses
ExternalTaskSensor with execution_delta. All three DAGs are manual-only
(schedule=None); the "supermarkets" are files you create yourself with
docker compose exec, so nothing is downloaded.
"""

import csv
import datetime
import shutil
from pathlib import Path

import pendulum

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, task

BASE = Path("/tmp/airflow-book/ch06")
SUPERMARKETS = [1, 2, 3, 4]


def _wait_for_supermarket(supermarket_id, ds):
    # 데이터 파일이 하나 이상 있고, 다 올렸다는 _SUCCESS 표시도 있어야 True입니다.
    folder = BASE / f"supermarket_{supermarket_id}" / ds
    data_files = list(folder.glob("data-*.csv"))
    success_file = folder / "_SUCCESS"
    print(f"{folder}: data files={len(data_files)}, _SUCCESS={success_file.exists()}")
    return bool(data_files) and success_file.exists()


@task
def copy_to_raw(supermarket_id, ds=None):
    source = BASE / f"supermarket_{supermarket_id}" / ds
    target = BASE / "raw" / f"supermarket_{supermarket_id}" / ds
    target.mkdir(parents=True, exist_ok=True)
    for data_file in sorted(source.glob("data-*.csv")):
        shutil.copy(data_file, target / data_file.name)
    print(f"copied to {target}")


@task
def process_supermarket(supermarket_id, ds=None):
    folder = BASE / "raw" / f"supermarket_{supermarket_id}" / ds
    total = 0
    for data_file in sorted(folder.glob("data-*.csv")):
        with data_file.open(encoding="utf-8") as source:
            total += sum(int(row["amount"]) for row in csv.DictReader(source))
    print(f"supermarket {supermarket_id} on {ds}: total amount = {total}")
    return total


with DAG(
    dag_id="ch06_ingest_supermarket",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    tags=["book", "chapter06"],
):
    for supermarket_id in SUPERMARKETS:
        wait = PythonSensor(
            task_id=f"wait_for_supermarket_{supermarket_id}",
            python_callable=_wait_for_supermarket,
            op_kwargs={"supermarket_id": supermarket_id},
            # 확인할 때만 워커 슬롯을 쓰고, 기다리는 동안은 슬롯을 돌려줍니다.
            mode="reschedule",
            poke_interval=10,
            # 기본값은 7일입니다. 실습에서는 10분 안에 오지 않으면 실패시킵니다.
            timeout=600,
        )
        copied = copy_to_raw.override(task_id=f"copy_to_raw_supermarket_{supermarket_id}")(supermarket_id)
        processed = process_supermarket.override(task_id=f"process_supermarket_{supermarket_id}")(
            supermarket_id
        )
        # 집계 DAG를 슈퍼마켓마다 따로 실행합니다. conf로 어느 슈퍼마켓인지 넘깁니다.
        trigger = TriggerDagRunOperator(
            task_id=f"trigger_create_metrics_{supermarket_id}",
            trigger_dag_id="ch06_create_metrics",
            conf={"supermarket_id": supermarket_id},
        )
        wait >> copied >> processed >> trigger


with DAG(
    dag_id="ch06_create_metrics",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    # 트리거로만 실행하므로 일정이 없습니다.
    schedule=None,
    tags=["book", "chapter06"],
):

    @task
    def compute_metrics(dag_run=None):
        # TriggerDagRunOperator·CLI·REST API가 넘긴 conf를 그대로 읽습니다.
        print(f"run_id={dag_run.run_id}, run_type={dag_run.run_type}, conf={dag_run.conf}")

    @task
    def update_dashboard():
        print("update dashboard")

    compute_metrics() >> update_dashboard()


with DAG(
    dag_id="ch06_supermarket_report",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    tags=["book", "chapter06"],
):
    # 이 DAG는 20:00, 수집 DAG는 16:00 실행이라고 가정합니다.
    # 4시간 앞(16:00) 실행의 process 태스크 네 개가 모두 성공했는지 확인합니다.
    wait_for_ingest = ExternalTaskSensor(
        task_id="wait_for_process_supermarket",
        external_dag_id="ch06_ingest_supermarket",
        external_task_ids=[f"process_supermarket_{i}" for i in SUPERMARKETS],
        execution_delta=datetime.timedelta(hours=4),
        mode="reschedule",
        poke_interval=10,
        timeout=120,
    )

    @task
    def report(ds=None):
        print(f"all supermarkets processed for {ds}: build report")

    wait_for_ingest >> report()
