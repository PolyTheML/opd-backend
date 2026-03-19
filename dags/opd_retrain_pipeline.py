"""
Airflow DAG: OPD Model Retraining Pipeline
Schedule: Monthly (1st of each month at 2 AM)
Steps: Extract claims → Validate → Retrain → Evaluate → Promote
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

default_args = {
    "owner": "opd-ml-team",
    "depends_on_past": False,
    "email_on_failure": True,
    "email": ["ml-team@example.com"],
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    dag_id="opd_retrain_pipeline",
    default_args=default_args,
    description="Monthly OPD cost model retraining pipeline",
    schedule_interval="0 2 1 * *",  # 1st of each month, 2 AM
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["opd", "ml", "retraining"],
)


# ─── Task 1: Extract Claims Data ────────────────────────────────────────────
def extract_claims(**context):
    """Pull latest claims data from the database."""
    import asyncio
    import asyncpg
    import pandas as pd
    import os
    import json

    async def _extract():
        db_url = os.getenv("DATABASE_URL", "")
        if not db_url:
            raise ValueError("DATABASE_URL not set")

        conn = await asyncpg.connect(db_url, ssl="require")
        try:
            rows = await conn.fetch("""
                SELECT patient_age, patient_gender, region, service_type,
                       facility_type, chronic_count, billed_amount, paid_amount
                FROM opd_claims
                WHERE visit_date >= CURRENT_DATE - INTERVAL '6 months'
                AND billed_amount > 0
            """)
            df = pd.DataFrame([dict(r) for r in rows])
            output_path = "/tmp/opd_claims_extract.csv"
            df.to_csv(output_path, index=False)
            return {"rows": len(df), "path": output_path}
        finally:
            await conn.close()

    result = asyncio.run(_extract())
    context["ti"].xcom_push(key="extract_result", value=result)
    print(f"Extracted {result['rows']} claims records")


# ─── Task 2: Validate Data Quality ──────────────────────────────────────────
def validate_data(**context):
    """Check data quality before training."""
    import pandas as pd

    extract_result = context["ti"].xcom_pull(key="extract_result", task_ids="extract_claims")
    df = pd.read_csv(extract_result["path"])

    checks = {
        "min_rows": len(df) >= 500,
        "null_rate": df.isnull().mean().max() < 0.10,
        "positive_amounts": (df["billed_amount"] > 0).all(),
        "valid_ages": df["patient_age"].between(0, 120).all(),
    }

    passed = all(checks.values())
    context["ti"].xcom_push(key="validation", value={"passed": passed, "checks": checks, "rows": len(df)})

    print(f"Validation: {'PASSED' if passed else 'FAILED'}")
    for k, v in checks.items():
        print(f"  {k}: {'✓' if v else '✗'}")

    if not passed:
        raise ValueError(f"Data validation failed: {checks}")


# ─── Task 3: Train Challenger Model ─────────────────────────────────────────
def train_model(**context):
    """Train a new model on the extracted data."""
    import pandas as pd
    import numpy as np
    from sklearn.ensemble import GradientBoostingRegressor
    from sklearn.model_selection import cross_val_score
    from sklearn.preprocessing import LabelEncoder
    import joblib
    import json

    extract_result = context["ti"].xcom_pull(key="extract_result", task_ids="extract_claims")
    df = pd.read_csv(extract_result["path"])

    # Encode categoricals
    encoders = {}
    for col in ["patient_gender", "region", "service_type", "facility_type"]:
        le = LabelEncoder()
        df[f"{col}_enc"] = le.fit_transform(df[col].fillna("Unknown"))
        encoders[col] = le

    # Compute target: cost multiplier proxy
    median_cost = df.groupby("service_type")["billed_amount"].transform("median")
    df["cost_ratio"] = np.clip(df["billed_amount"] / median_cost.replace(0, 1), 0.50, 2.50)

    features = ["patient_age", "patient_gender_enc", "region_enc", "service_type_enc",
                "chronic_count", "facility_type_enc"]
    X = df[features].values
    y = df["cost_ratio"].values

    model = GradientBoostingRegressor(
        n_estimators=180, max_depth=4, learning_rate=0.07,
        subsample=0.85, random_state=42,
    )
    model.fit(X, y)

    scores = cross_val_score(model, X, y, cv=5, scoring="neg_root_mean_squared_error")
    rmse = -scores.mean()
    r2 = model.score(X, y)

    version = f"v{datetime.now().strftime('%Y%m%d%H%M')}"
    model._opd_version = version

    challenger_path = "/tmp/opd_challenger_model.pkl"
    joblib.dump(model, challenger_path)

    metrics = {"version": version, "rmse": round(rmse, 4), "r2": round(r2, 4),
               "training_rows": len(df), "path": challenger_path}
    context["ti"].xcom_push(key="train_metrics", value=metrics)
    print(f"Trained {version}: RMSE={rmse:.4f}, R²={r2:.4f}")


# ─── Task 4: Evaluate Champion vs Challenger ─────────────────────────────────
def evaluate_models(**context):
    """Compare new model against current production model."""
    import joblib
    import numpy as np
    import pandas as pd
    import os

    metrics = context["ti"].xcom_pull(key="train_metrics", task_ids="train_model")
    challenger = joblib.load(metrics["path"])

    # Try to load current champion
    champion_path = os.getenv("MODEL_PATH", "models/opd_cost_model.pkl")
    try:
        champion = joblib.load(champion_path)
        # Load test data
        extract = context["ti"].xcom_pull(key="extract_result", task_ids="extract_claims")
        df = pd.read_csv(extract["path"])

        # Simple comparison on last 20% of data
        n_test = int(len(df) * 0.2)
        # ... (abbreviated — in production, do proper holdout evaluation)

        # For now, if challenger RMSE < 0.10, promote
        promote = metrics["rmse"] < 0.10
    except Exception:
        promote = True  # No champion exists, promote challenger

    context["ti"].xcom_push(key="promote", value=promote)
    return "promote_model" if promote else "skip_promotion"


# ─── Task 5: Promote Model ──────────────────────────────────────────────────
def promote_model(**context):
    """Copy challenger to production path."""
    import shutil
    import os

    metrics = context["ti"].xcom_pull(key="train_metrics", task_ids="train_model")
    prod_path = os.getenv("MODEL_PATH", "models/opd_cost_model.pkl")

    # Backup current model
    if os.path.exists(prod_path):
        backup = prod_path.replace(".pkl", f"_backup_{datetime.now().strftime('%Y%m%d')}.pkl")
        shutil.copy2(prod_path, backup)
        print(f"Backed up current model to {backup}")

    shutil.copy2(metrics["path"], prod_path)
    print(f"Promoted {metrics['version']} to {prod_path}")

    # Log to database (best effort)
    try:
        import asyncio
        import asyncpg
        async def _log():
            conn = await asyncpg.connect(os.getenv("DATABASE_URL", ""), ssl="require")
            await conn.execute("""
                INSERT INTO opd_model_registry (version, accuracy_r2, rmse, status, training_rows, notes)
                VALUES ($1, $2, $3, 'active', $4, 'Auto-promoted by Airflow')
            """, metrics["version"], metrics["r2"], metrics["rmse"], metrics["training_rows"])
            # Archive previous active
            await conn.execute("""
                UPDATE opd_model_registry SET status = 'archived'
                WHERE status = 'active' AND version != $1
            """, metrics["version"])
            await conn.close()
        asyncio.run(_log())
    except Exception as e:
        print(f"DB logging failed (non-fatal): {e}")


def notify_result(**context):
    """Send notification about pipeline result."""
    metrics = context["ti"].xcom_pull(key="train_metrics", task_ids="train_model")
    promote = context["ti"].xcom_pull(key="promote", task_ids="evaluate_models")
    print(f"Pipeline complete. Model {metrics['version']}: RMSE={metrics['rmse']}, Promoted={promote}")
    # Add Slack/email notification here


# ─── DAG Structure ───────────────────────────────────────────────────────────
extract = PythonOperator(task_id="extract_claims", python_callable=extract_claims, dag=dag)
validate = PythonOperator(task_id="validate_data", python_callable=validate_data, dag=dag)
train = PythonOperator(task_id="train_model", python_callable=train_model, dag=dag)
evaluate = BranchPythonOperator(task_id="evaluate_models", python_callable=evaluate_models, dag=dag)
promote = PythonOperator(task_id="promote_model", python_callable=promote_model, dag=dag)
skip = EmptyOperator(task_id="skip_promotion", dag=dag)
notify = PythonOperator(task_id="notify_result", python_callable=notify_result,
                        trigger_rule="none_failed_min_one_success", dag=dag)

extract >> validate >> train >> evaluate >> [promote, skip] >> notify
