"""Model, baselines, metrics and drift."""

from __future__ import annotations

import json

import lightgbm as lgb
import numpy as np
import pandas as pd

from .features import CATEGORICAL, FEATURES

PARAMS = {
    "objective": "poisson",  # hourly counts: mostly small, never negative
    "learning_rate": 0.08,
    "num_leaves": 63,
    "min_data_in_leaf": 200,
    "feature_fraction": 0.9,
    "bagging_fraction": 0.8,
    "bagging_freq": 1,
    "lambda_l2": 1.0,
    "num_threads": 2,
    "verbose": -1,
    "seed": 7,
}
MAX_ROUNDS = 1500
EARLY_STOP = 50
VALIDATION_DAYS = 14

DRIFT_FEATURES = ["temperature_c", "precipitation_mm", "lag_168h", "mean_28d", "same_hour_mean_4w"]


def fit(train: pd.DataFrame) -> tuple[lgb.Booster, dict]:
    """Train on all but the last VALIDATION_DAYS, which decide when to stop adding trees."""
    cut = train["hour"].max() - pd.Timedelta(days=VALIDATION_DAYS)
    tr, va = train[train["hour"] <= cut], train[train["hour"] > cut]
    dtr = lgb.Dataset(tr[FEATURES], tr["target"], categorical_feature=CATEGORICAL, free_raw_data=False)
    dva = lgb.Dataset(va[FEATURES], va["target"], categorical_feature=CATEGORICAL, reference=dtr)
    model = lgb.train(PARAMS, dtr, MAX_ROUNDS, valid_sets=[dva],
                      callbacks=[lgb.early_stopping(EARLY_STOP, verbose=False)])
    return model, {"best_iteration": model.best_iteration, "train_rows": len(tr), "validation_rows": len(va)}


def predict(model, df: pd.DataFrame) -> np.ndarray:
    return np.clip(model.predict(df[FEATURES]), 0, None)


def baselines(df: pd.DataFrame) -> dict[str, np.ndarray]:
    return {
        # same hour, one week earlier
        "seasonal_naive": df["lag_168h"].fillna(0).to_numpy(),
        # same hour over the last four weeks
        "same_hour_4w": df["same_hour_mean_4w"].fillna(df["mean_28d"]).fillna(0).to_numpy(),
    }


def metrics(y: np.ndarray, pred: np.ndarray, hour: pd.Series | None = None, weekday: pd.Series | None = None) -> dict:
    y, pred = np.asarray(y, float), np.asarray(pred, float)
    err = np.abs(y - pred)
    out = {
        "mae": float(err.mean()),
        "rmse": float(np.sqrt(((y - pred) ** 2).mean())),
        # weighted absolute percentage error: total error / total trips
        "wape": float(err.sum() / max(y.sum(), 1e-9)),
        "bias": float((pred.sum() - y.sum()) / max(y.sum(), 1e-9)),
    }
    if hour is not None and weekday is not None:
        peak = (np.asarray(weekday) < 5) & np.isin(np.asarray(hour), [7, 8, 9, 16, 17, 18])
        if peak.any():
            out["wape_weekday_peaks"] = float(err[peak].sum() / max(y[peak].sum(), 1e-9))
    return out


# ---- Drift: population stability index ----

def profile(df: pd.DataFrame, cols=DRIFT_FEATURES, bins: int = 10) -> dict:
    """Bin edges (deciles of the training data) and the share of training rows in each bin."""
    out = {}
    for c in cols:
        x = df[c].dropna().to_numpy()
        edges = np.unique(np.quantile(x, np.linspace(0, 1, bins + 1)))
        if len(edges) < 3:  # nearly constant (e.g. rain): fall back to fixed bins
            edges = np.unique(np.concatenate([[x.min()], np.linspace(x.min(), x.max() + 1e-9, bins + 1)]))
        counts, _ = np.histogram(np.clip(x, edges[0], edges[-1]), edges)
        out[c] = {"edges": edges.tolist(), "share": (counts / max(counts.sum(), 1)).tolist(),
                  "missing": float(df[c].isna().mean())}
    return out


def psi(reference: dict, df: pd.DataFrame) -> dict[str, float]:
    """PSI per feature: below 0.1 stable, 0.1 to 0.25 moderate shift, above 0.25 large shift."""
    out = {}
    for c, ref in reference.items():
        x = df[c].dropna().to_numpy()
        edges = np.asarray(ref["edges"])
        counts, _ = np.histogram(np.clip(x, edges[0], edges[-1]), edges)
        cur = counts / max(counts.sum(), 1)
        r = np.clip(np.asarray(ref["share"]), 1e-4, None)
        cur = np.clip(cur, 1e-4, None)
        out[c] = float(np.sum((cur - r) * np.log(cur / r)))
    return out


def importance(model: lgb.Booster) -> dict[str, float]:
    gain = model.feature_importance("gain")
    total = gain.sum() or 1
    return dict(sorted(((f, round(float(g / total), 4)) for f, g in zip(model.feature_name(), gain, strict=True)),
                       key=lambda kv: -kv[1]))


def dumps(d) -> str:
    return json.dumps(d, indent=2, default=str)
