from datetime import datetime
from airflow.sdk import dag, task

from reddit_stock.s3.minio.minio_client import MinioClient 

@dag(
    dag_id="reddit_stock",
    description="Reddit stock pipeline",
    default_args={"owner": "group_7"},
    tags=["dem", "reddit", "stock"],
    start_date=datetime(2025, 1, 1),
    schedule="0 9 * * *",
    end_date=datetime(2026, 1, 1),
    catchup=False,
)
def reddit_stock_dag():
    s3_client = MinioClient()
    bucket_name = "dem-reddit-stock-pipeline"

    @task()
    def start_pipeline() -> None:
        print(f"Reddit-Stock pipeline has started!")

    @task(task_id="ensure_bucket")
    def ensure_bucket():
        s3_client.ensure_bucket(bucket_name)
        print(f"Bucket: {bucket_name}")

    @task()
    def end_pipeline() -> None:
        print(f"Reddit-Stock pipeline finished successfully!")
    
    
    start_pipeline() >> \
    ensure_bucket() >> \
    end_pipeline()
        
        
reddit_stock_dag()
