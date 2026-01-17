import os
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import streamlit as st

import mlflow
from mlflow.tracking import MlflowClient



# Configuration
FEATURE_COLS = [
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

st.set_page_config(
    page_title="Reddit × Stock Dashboard",
    layout="wide",
)

def env(name: str, default: str) -> str:
    return os.getenv(name, default)

S3_ENDPOINT = env("S3_ENDPOINT", "http://minio:9000")
AWS_ACCESS_KEY_ID = env("AWS_ACCESS_KEY_ID", "minioadmin")
AWS_SECRET_ACCESS_KEY = env("AWS_SECRET_ACCESS_KEY", "minioadmin")

STOCK_BUCKET = env("STOCK_BUCKET", "stock-data-raw")
REDDIT_BUCKET = env("REDDIT_BUCKET", "reddit-data-raw")
FEATURES_BUCKET = env("FEATURES_BUCKET", "reddit-stock-features")

MLFLOW_TRACKING_URI = env("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MLFLOW_EXPERIMENT_NAME = env(
    "MLFLOW_EXPERIMENT_NAME",
    "reddit_stock_classification",
)


# Helpers
def s3_storage_options() -> dict:
    return {
        "key": AWS_ACCESS_KEY_ID,
        "secret": AWS_SECRET_ACCESS_KEY,
        "client_kwargs": {"endpoint_url": S3_ENDPOINT},
    }


def set_mlflow_env():
    os.environ["MLFLOW_S3_ENDPOINT_URL"] = S3_ENDPOINT
    os.environ["AWS_ACCESS_KEY_ID"] = AWS_ACCESS_KEY_ID
    os.environ["AWS_SECRET_ACCESS_KEY"] = AWS_SECRET_ACCESS_KEY
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
    os.environ["MLFLOW_S3_IGNORE_SET_CONTENT_LENGTH"] = "true"
    os.environ["GIT_PYTHON_REFRESH"] = "quiet"


@st.cache_data(ttl=30)
def read_metadata_date(bucket: str, key: str = "metadata/last_ingested.txt") -> str:
    import boto3

    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name="us-east-1",
    )

    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
        return obj["Body"].read().decode("utf-8").strip()
    except Exception:
        return "Not available"


@st.cache_data(ttl=60)
def load_features_df() -> pd.DataFrame:
    path = f"s3://{FEATURES_BUCKET}/features/"
    df = pd.read_parquet(
        path,
        engine="pyarrow",
        storage_options=s3_storage_options(),
    )

    if df.empty:
        return df

    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"]).dt.date

    df = df.sort_values(["ticker", "date"])
    df["next_close"] = df.groupby("ticker")["close"].shift(-1)

    df["movement"] = np.sign(df["next_close"] - df["close"])
    df["movement"] = df["movement"].map({
        1.0: "Up",
        -1.0: "Down",
        0.0: "Stable",
    })

    return df


@st.cache_resource(ttl=60)
def load_production_model():
    set_mlflow_env()
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

    try:
        model = mlflow.sklearn.load_model(
            "models:/reddit_stock_direction_model/Production"
        )
        return model, None
    except Exception as e:
        return None, str(e)


@st.cache_data(ttl=60)
def get_production_run():
    set_mlflow_env()
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

    client = MlflowClient()
    exp = client.get_experiment_by_name(MLFLOW_EXPERIMENT_NAME)
    if not exp:
        return None

    runs = client.search_runs(
        experiment_ids=[exp.experiment_id],
        order_by=["attributes.start_time DESC"],
        max_results=1,
    )
    return runs[0] if runs else None


# UI
st.title("Reddit Sentiment × Stock Movement")
st.caption(
    "Dashboard demonstrating the output of the automated "
    "Data Engineering & MLOps pipeline"
)

colA, colB, colC = st.columns(3)
with colA:
    st.metric(
        "Stock last ingested",
        read_metadata_date(STOCK_BUCKET),
    )
with colB:
    st.metric(
        "Reddit last ingested",
        read_metadata_date(REDDIT_BUCKET),
    )
with colC:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    st.metric("Dashboard time (UTC)", now)


# Load data
df = load_features_df()
if df.empty:
    st.warning(
        "No feature data found in MinIO. "
        "Run the pipeline before opening the dashboard."
    )
    st.stop()

tickers = sorted(
    t for t in df["ticker"].dropna().unique().tolist()
    if str(t).strip() != ""
)

selected_ticker = st.sidebar.selectbox(
    "Ticker",
    tickers,
    index=0,
)

days = st.sidebar.slider(
    "Days to show",
    min_value=7,
    max_value=90,
    value=30,
    step=1,
)

df_t = df[df["ticker"] == selected_ticker].copy()
df_t = df_t.dropna(subset=["date"]).sort_values("date")

cutoff = df_t["date"].max()
min_date = (pd.to_datetime(cutoff) - pd.Timedelta(days=days)).date()
df_recent = df_t[df_t["date"] >= min_date].copy()


# Charts
left, right = st.columns(2)

with left:
    st.subheader("Recent stock price and Reddit sentiment")

    chart_df = df_recent[["date", "close", "avg_sentiment"]].copy()
    chart_df["date"] = pd.to_datetime(chart_df["date"])
    chart_df = chart_df.set_index("date")

    st.caption("Stock closing price")
    st.line_chart(chart_df[["close"]], height=220)

    st.caption("Average Reddit sentiment")
    st.line_chart(chart_df[["avg_sentiment"]], height=220)


# Predictions
with right:
    st.subheader("Predictions using Production model")

    model, model_error = load_production_model()
    run = get_production_run()

    if model is None:
        st.warning(
            "No Production model available yet. "
            "Run the model_training DAG first."
        )
    else:
        st.caption(
            "Predictions are generated using the latest trained "
            "Production model on recent feature data."
        )

        pred_df = (
            df_recent
            .dropna(subset=FEATURE_COLS)
            .sort_values("date")
            .tail(15)
        )

        if pred_df.empty:
            st.warning("Not enough complete feature rows to predict.")
        else:
            X = pred_df[FEATURE_COLS]
            yhat = model.predict(X)

            out = pred_df[
                ["date", "close", "avg_sentiment", "num_posts", "movement"]
            ].copy()
            out["prediction"] = yhat

            if run:
                st.caption(f"MLflow run ID: {run.info.run_id}")

            st.dataframe(
                out.sort_values("date", ascending=False),
                use_container_width=True,
            )


# Raw data preview
st.subheader("Recent feature rows (preview)")
st.dataframe(
    df_recent.sort_values("date", ascending=False).head(50),
    use_container_width=True,
)
