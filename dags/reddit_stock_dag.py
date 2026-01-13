
from datetime import datetime

from airflow.sdk import dag, task

from dags.groups.feature_engineering import feature_engineering_group
from dags.groups.model_training import model_training_group
from dags.groups.reddit_ingestion import reddit_ingestion_group
from dags.groups.stock_ingestion import stock_ingestion_group


@dag(
    dag_id="reddit_stock",
    description="Reddit stock pipeline",
    default_args={"owner": "group_7"},
    tags=["dem", "reddit", "stock"],
    start_date=datetime(2025, 1, 1),
    schedule="0 9 * * *",
    catchup=False,
)
def reddit_stock_dag():
    @task()
    def start_pipeline() -> None:
        print(f"Reddit-Stock pipeline has started!")

    @task()
    def end_pipeline() -> None:
        print(f"Reddit-Stock pipeline finished successfully!")

    start_pipeline() >> \
    [stock_ingestion_group(), reddit_ingestion_group()] >> \
    feature_engineering_group() >> \
    model_training_group() >> \
    end_pipeline()

reddit_stock_dag()
