from datetime import datetime

from airflow.sdk import dag, task

from src.config.settings import (
    ARTIFACTS_BUCKET,
    FEATURES_BUCKET,
    FEATURES_PREFIX,
    MINIO_ACCESS_KEY,
    MINIO_SECRET_KEY,
    MLFLOW_S3_ENDPOINT_URL,
    MLFLOW_TRACKING_URI
)
from src.storage.minio_client import MinioClient
from src.utils.logging import log_dataframe


@dag(
    dag_id="model_training",
    description="Train and register Reddit–Stock classification model",
    tags=["ml", "mlflow", "training", "retraining"],
    start_date=datetime(2025, 1, 1),
    schedule="0 9 * * *",
    catchup=False,
)
def model_training_dag():
    s3_client = MinioClient()

    @task
    def ensure_bucket():
        s3_client.ensure_bucket(ARTIFACTS_BUCKET)
        print(f"[Training] Bucket ensured: {ARTIFACTS_BUCKET}")

    @task
    def train_model():
        import os
        import mlflow
        import pandas as pd
        import numpy as np
        from sklearn.linear_model import LogisticRegression
        from sklearn.metrics import accuracy_score, f1_score
        from mlflow.tracking import MlflowClient

        os.environ["MLFLOW_S3_ENDPOINT_URL"] = MLFLOW_S3_ENDPOINT_URL
        os.environ["AWS_ACCESS_KEY_ID"] = MINIO_ACCESS_KEY
        os.environ["AWS_SECRET_ACCESS_KEY"] = MINIO_SECRET_KEY
        os.environ["MLFLOW_S3_IGNORE_SET_CONTENT_LENGTH"] = "true"
        os.environ["GIT_PYTHON_REFRESH"] = "quiet"

        mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
        mlflow.set_experiment("reddit_stock_classification")

        print("[Training] Reading feature data")
        df = pd.read_parquet(
            f"s3://{FEATURES_BUCKET}/{FEATURES_PREFIX}/",
            engine="pyarrow",
            storage_options={
                "key": MINIO_ACCESS_KEY,
                "secret": MINIO_SECRET_KEY,
                "client_kwargs": {
                    "endpoint_url": MLFLOW_S3_ENDPOINT_URL
                },
            },
        )

        if df.empty:
            print("[Training] No new features available, skipping retraining")
            return

        print(f"[Training] Loaded {len(df)} rows")
        log_dataframe(df, name="RedditStockFeatures")

        df = df.sort_values(["ticker", "date"])
        df["next_close"] = df.groupby("ticker")["close"].shift(-1)
        df = df.dropna(subset=["next_close"])

        df["target"] = np.sign(df["next_close"] - df["close"])
        df["target"] = df["target"].map({
            1: "Up",
            -1: "Down",
            0: "Stable",
        })

        df = df[df["target"].isin(["Up", "Down"])]

        feature_cols = [
            "open",
            "high",
            "low",
            "close",
            "volume",
            "num_posts",
            "avg_score",
            "avg_num_comments",
            "avg_sentiment",
        ]

        X = df[feature_cols]
        y = df["target"]

        split_idx = int(len(df) * 0.8)

        X_train, X_test = X.iloc[:split_idx], X.iloc[split_idx:]
        y_train, y_test = y.iloc[:split_idx], y.iloc[split_idx:]

        model = LogisticRegression(max_iter=1000)
        model.fit(X_train, y_train)

        y_pred = model.predict(X_test)

        acc = accuracy_score(y_test, y_pred)
        f1 = f1_score(y_test, y_pred, average="macro")

        print(f"[Training] Accuracy: {acc:.4f}")
        print(f"[Training] F1-macro: {f1:.4f}")

        with mlflow.start_run():
            mlflow.log_param("model_type", "LogisticRegression")
            mlflow.log_param("max_iter", 1000)
            mlflow.log_param("n_features", X.shape[1])
            mlflow.log_metric("accuracy", acc)
            mlflow.log_metric("f1_macro", f1)

            import mlflow.sklearn
            mlflow.sklearn.log_model(
                model,
                artifact_path="model",
                registered_model_name="reddit_stock_direction_model",
            )

            client = MlflowClient()

            latest_versions = client.get_latest_versions(
                "reddit_stock_direction_model", stages=["None"]
            )

            if latest_versions:
                client.transition_model_version_stage(
                    name="reddit_stock_direction_model",
                    version=latest_versions[0].version,
                    stage="Production",
                )
            print("[Training] Model promoted to Production")

        print("[Training] Model logged to MLflow")

    ensure_bucket() >> train_model()


model_training_dag()
