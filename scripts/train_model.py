"""
Train OPD cost multiplier model on synthetic outpatient data.
Usage: python scripts/train_model.py
"""

import os
import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.model_selection import cross_val_score
import joblib

SEED = 42
N_SAMPLES = 8000
OUTPUT_PATH = os.path.join(os.path.dirname(__file__), "..", "models", "opd_cost_model.pkl")

REGION_FACTORS = [1.20, 1.05, 0.90, 1.10, 0.85, 0.75]
GENDER_FACTORS = [1.00, 1.02, 1.00]
FACILITY_FACTORS = [0.60, 1.00, 0.80, 1.25]

def age_factor(age):
    if age <= 5: return 1.15
    if age <= 17: return 0.90
    if age <= 30: return 0.95
    if age <= 45: return 1.00
    if age <= 60: return 1.15
    return 1.35

SERVICE_FACTORS = [0.85, 1.10, 1.00, 1.30]  # consultation, specialist, lab, procedure

def generate_data(n, seed):
    rng = np.random.RandomState(seed)
    ages = rng.randint(1, 90, size=n)
    genders = rng.choice([0, 1, 2], size=n, p=[0.48, 0.48, 0.04])
    regions = rng.choice(list(range(6)), size=n)
    services = rng.choice(list(range(4)), size=n, p=[0.35, 0.25, 0.25, 0.15])
    chronic = rng.choice(list(range(6)), size=n, p=[0.50, 0.20, 0.15, 0.08, 0.05, 0.02])
    facilities = rng.choice(list(range(4)), size=n, p=[0.20, 0.40, 0.25, 0.15])

    multipliers = np.ones(n)
    for i in range(n):
        m = (age_factor(ages[i]) * GENDER_FACTORS[genders[i]] *
             REGION_FACTORS[regions[i]] * SERVICE_FACTORS[services[i]] *
             FACILITY_FACTORS[facilities[i]] * (1.0 + chronic[i] * 0.08))
        noise = rng.normal(0, 0.04)
        multipliers[i] = np.clip(m + noise, 0.50, 2.50)

    return pd.DataFrame({
        "age": ages, "gender_enc": genders, "region_enc": regions,
        "service_enc": services, "chronic": chronic, "facility_enc": facilities,
        "cost_multiplier": multipliers.round(3),
    })

def train():
    print(f"Generating {N_SAMPLES} synthetic OPD records...")
    df = generate_data(N_SAMPLES, SEED)

    X = df[["age", "gender_enc", "region_enc", "service_enc", "chronic", "facility_enc"]].values
    y = df["cost_multiplier"].values

    print("Training GradientBoostingRegressor...")
    mdl = GradientBoostingRegressor(
        n_estimators=180, max_depth=4, learning_rate=0.07,
        subsample=0.85, random_state=SEED,
    )
    mdl.fit(X, y)

    scores = cross_val_score(mdl, X, y, cv=5, scoring="neg_root_mean_squared_error")
    print(f"5-fold CV RMSE: {-scores.mean():.4f}")
    print(f"Training R²:    {mdl.score(X, y):.4f}")

    features = ["age", "gender", "region", "service_type", "chronic", "facility"]
    for name, imp in sorted(zip(features, mdl.feature_importances_), key=lambda x: -x[1]):
        print(f"  {name:15s} {imp:.3f} {'█' * int(imp * 50)}")

    mdl._opd_version = "v1.0.0"
    os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)
    joblib.dump(mdl, OUTPUT_PATH)
    print(f"\nModel saved to {OUTPUT_PATH} ({os.path.getsize(OUTPUT_PATH) / 1024:.0f} KB)")

    test = np.array([[35, 0, 0, 1, 0, 1]])
    print(f"Sanity check — 35M Phnom Penh specialist private: {mdl.predict(test)[0]:.3f}×")

if __name__ == "__main__":
    train()
