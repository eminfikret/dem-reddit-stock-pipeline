import pandas as pd

def log_dataframe(
    df: pd.DataFrame,
    name: str,
    max_rows: int = 5,
) -> None:
    if df is None or df.empty:
        print(f"[{name}] DataFrame is empty")
        return

    print(f"\n[{name}] DataFrame summary")
    print(f"[{name}] Shape: {df.shape}")
    print(f"[{name}] Columns: {list(df.columns)}")

    if "date" in df.columns:
        print(
            f"[{name}] Date range: "
            f"{df['date'].min()} -> {df['date'].max()}"
        )

    print(f"[{name}] Preview (first {max_rows} rows):")
    print(df.head(max_rows).to_string(index=False))
    print("-" * 80)
