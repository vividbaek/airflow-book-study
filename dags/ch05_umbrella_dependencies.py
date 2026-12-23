"""Chapter 5: task dependencies, branching, trigger rules, XCom and TaskFlow in Airflow 3.

Inspired by the Umbrella DAG examples (not copied):
https://github.com/BasPH/data-pipelines-with-apache-airflow/tree/master/chapter05

Changes: public SDK and standard-provider imports, EmptyOperator instead of
DummyOperator, @task.branch on data_interval_start instead of execution_date,
none_failed_min_one_success for the branch join, LatestOnlyOperator from the
standard provider, and TaskFlow return values instead of explicit xcom_push.
Every task only prints a message; nothing is downloaded, trained or deployed.
"""

import uuid

import pendulum

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
from airflow.sdk import DAG, CronDataIntervalTimetable, task

# 이 날짜부터 맡은 구간의 판매 데이터는 새 ERP 시스템에서 가져온다고 가정합니다.
ERP_CHANGE_DATE = pendulum.datetime(2026, 11, 10, tz="UTC")


@task
def fetch_weather(data_interval_start):
    print(f"fetch weather for {data_interval_start.date()}")


@task
def clean_weather():
    print("clean weather data")


@task.branch
def pick_erp_system(data_interval_start):
    # 반환한 task_id의 태스크만 실행되고, 바로 아래의 나머지 태스크는 건너뜁니다.
    if data_interval_start < ERP_CHANGE_DATE:
        return "fetch_sales_old"
    return "fetch_sales_new"


@task
def fetch_sales_old(data_interval_start):
    print(f"fetch sales for {data_interval_start.date()} from the old ERP (file download)")


@task
def clean_sales_old():
    print("unzip, add customer info, clean old-format sales")


@task
def fetch_sales_new(data_interval_start):
    print(f"fetch sales for {data_interval_start.date()} from the new ERP (REST API)")


@task
def clean_sales_new():
    print("clean new-format sales")


@task
def join_datasets():
    print("join weather and sales data")


@task
def train_model():
    model_id = str(uuid.uuid4())
    print(f"trained model {model_id}")
    # 반환값은 XCom(키 return_value)에 저장되어 다음 태스크로 전달됩니다.
    return model_id


@task
def deploy_model(model_id):
    print(f"Deploying model {model_id}")


with DAG(
    dag_id="umbrella_dependencies",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["book", "chapter05"],
):
    start = EmptyOperator(task_id="start")

    # 팬아웃: start 하나 뒤에 날씨·판매 두 갈래가 동시에 시작할 수 있습니다.
    weather = fetch_weather()
    branch = pick_erp_system()
    start >> [weather, branch]
    cleaned_weather = clean_weather()
    weather >> cleaned_weather

    sales_old = fetch_sales_old()
    sales_new = fetch_sales_new()
    branch >> [sales_old, sales_new]
    cleaned_old = clean_sales_old()
    cleaned_new = clean_sales_new()
    sales_old >> cleaned_old
    sales_new >> cleaned_new

    # 두 브랜치를 한 태스크로 모읍니다. 기본 규칙(all_success)이면
    # 고르지 않은 브랜치가 건너뛰어져 이 태스크와 그 아래가 모두 건너뜁니다.
    join_erp_branch = EmptyOperator(
        task_id="join_erp_branch",
        trigger_rule="none_failed_min_one_success",
    )
    [cleaned_old, cleaned_new] >> join_erp_branch

    # 팬인: 날씨와 판매 정제가 모두 끝나야 결합합니다.
    joined = join_datasets()
    [cleaned_weather, join_erp_branch] >> joined

    # TaskFlow: 함수 호출로 XCom 전달과 의존성(train_model >> deploy_model)이 함께 생깁니다.
    model_id = train_model()
    joined >> model_id
    deployed = deploy_model(model_id)

    # 가장 최근 예약 구간의 실행에서만 배포하고, 백필 같은 과거 구간 실행에서는 건너뜁니다.
    latest_only = LatestOnlyOperator(task_id="latest_only")
    latest_only >> deployed
