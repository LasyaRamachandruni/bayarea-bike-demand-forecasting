"""Train and evaluate the "empty in 30 minutes" model from the bronze event table.

- Usable events: issue is null or late (late check-ins are real data, just out of order).
- Examples: every 5th minute per station, where the label is defined (station has bikes,
  and the past hour and next 30 minutes are known). Every 5th, not every minute: adjacent
  minutes are near-copies, and keeping them all inflates the data without adding information.
- Split by time: the last TEST_FRACTION of the period is the test set, with a 30-minute gap
  before it so no training label looks into test time.
- Baselines a rebalancing crew could use without a model: "2 bikes or fewer", and
  "the last 30 minutes' trend reaches 0 within 30 minutes".
- Metrics: average precision (PR-AUC: the classes are imbalanced), ROC-AUC, Brier score,
  calibration, and precision@20: of the 20 stations flagged at each moment, how many ran out.
"""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import lightgbm as lgb
import pandas as pd
import pyarrow.compute as pc
from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score

from .features import CATEGORICAL, FEATURES, HORIZON_MIN, add_features, add_label, station_frame
from .lake import Lake

TEST_FRACTION = 0.25
SAMPLE_EVERY_MIN = 5
PARAMS = {"objective": "binary", "learning_rate": 0.05, "num_leaves": 31, "min_data_in_leaf": 100,
          "feature_fraction": 0.9, "bagging_fraction": 0.8, "bagging_freq": 1, "lambda_l2": 1.0,
          "num_threads": 2, "verbose": -1, "seed": 7}


def load_events(lake: Lake) -> pd.DataFrame:
    t = lake.table("status_events").scan(
        selected_fields=("station_id", "event_time", "bikes", "ebikes", "docks", "bikes_disabled",
                         "docks_disabled", "is_renting", "issue")).to_arrow()
    t = t.filter(pc.or_kleene(pc.is_null(t["issue"]), pc.equal(t["issue"], "late")))  # kleene: null OR true = true
    df = t.to_pandas()
    df["t"] = (df["event_time"] - pd.Timestamp(0, tz="UTC")) // pd.Timedelta(seconds=1)
    df["capacity"] = df["bikes"] + df["bikes_disabled"] + df["docks"] + df["docks_disabled"]
    df["renting"] = df["is_renting"].astype(int)
    return df[["station_id", "t", "bikes", "ebikes", "docks", "capacity", "renting"]]


def build_dataset(events: pd.DataFrame, codes: dict[str, int]) -> pd.DataFrame:
    parts = []
    for sid, h in events.groupby("station_id"):
        f = add_label(add_features(station_frame(h), codes.get(sid, -1)))
        f = f[(f.index.minute % SAMPLE_EVERY_MIN == 0) & f["empty_30"].notna()]
        if len(f):
            parts.append(f.assign(station_id=sid))
    if not parts:
        raise ValueError("no labelled examples: not enough continuous history yet")
    return pd.concat(parts).rename_axis("minute").reset_index()


def precision_at_k(df: pd.DataFrame, score: str, k: int = 20) -> float:
    """At each moment, flag the k highest-scoring stations; the share of flags that ran out."""
    top = df.sort_values(score, ascending=False).groupby("minute").head(k)
    return float(top["empty_30"].mean())


def evaluate(df: pd.DataFrame, score: str) -> dict:
    y, p = df["empty_30"].to_numpy(), df[score].to_numpy()
    out = {"average_precision": float(average_precision_score(y, p)), "precision_at_20": precision_at_k(df, score)}
    if 0 < y.mean() < 1:
        out["roc_auc"] = float(roc_auc_score(y, p))
    if p.min() >= 0 and p.max() <= 1:
        out["brier"] = float(brier_score_loss(y, p))
    return out


def train(lake: Lake, out_dir: Path, log=print) -> dict:
    start = time.perf_counter()
    events = load_events(lake)
    codes = {sid: i for i, sid in enumerate(sorted(events["station_id"].unique()))}
    data = build_dataset(events, codes)
    first, last = data["minute"].min(), data["minute"].max()
    cut = first + (last - first) * (1 - TEST_FRACTION)
    train_df = data[data["minute"] <= cut - pd.Timedelta(minutes=HORIZON_MIN)]
    test = data[data["minute"] > cut].copy()
    if len(train_df) == 0 or len(test) == 0 or test["empty_30"].nunique() < 2:
        raise ValueError("not enough history for a train/test split with both classes yet")

    # last 15% of the training period decides when to stop adding trees
    vcut = train_df["minute"].quantile(0.85)
    tr, va = train_df[train_df["minute"] <= vcut], train_df[train_df["minute"] > vcut]
    dtr = lgb.Dataset(tr[FEATURES], tr["empty_30"], categorical_feature=CATEGORICAL)
    dva = lgb.Dataset(va[FEATURES], va["empty_30"], categorical_feature=CATEGORICAL, reference=dtr)
    model = lgb.train(PARAMS, dtr, 2000, valid_sets=[dva], callbacks=[lgb.early_stopping(50, verbose=False)])

    test["p_model"] = model.predict(test[FEATURES], num_iteration=model.best_iteration)
    test["p_rule_low"] = -test["bikes"]  # fewer bikes = more at risk ("2 or fewer" is a threshold on this)
    test["p_trend"] = -(test["bikes"] + test["d_bikes_30"].fillna(0))  # where the 30-minute trend lands
    results = {name: evaluate(test, col) for name, col in
               (("model", "p_model"), ("rule_fewest_bikes", "p_rule_low"), ("trend_30min", "p_trend"))}
    rule = test["bikes"] <= 2
    results["rule_2_or_fewer_bikes"] = {
        "precision": float(test.loc[rule, "empty_30"].mean()) if rule.any() else None,
        "recall": float(rule[test["empty_30"] == 1].mean())}
    thr = 0.5
    flag = test["p_model"] >= thr
    results["model_at_0_5"] = {"precision": float(test.loc[flag, "empty_30"].mean()) if flag.any() else None,
                               "recall": float(flag[test["empty_30"] == 1].mean())}
    bins = pd.cut(test["p_model"], [0, 0.1, 0.2, 0.4, 0.6, 0.8, 1.0], include_lowest=True)
    calib = test.groupby(bins, observed=True).agg(predicted=("p_model", "mean"), actual=("empty_30", "mean"),
                                                  n=("empty_30", "size")).reset_index()

    gain = model.feature_importance("gain")
    meta: dict[str, Any] = {
        "trained_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "data": {"events": int(len(events)), "stations": len(codes), "examples": int(len(data)),
                 "first": str(first), "last": str(last), "test_from": str(cut),
                 "train_examples": int(len(train_df)), "test_examples": int(len(test)),
                 "positive_rate_test": float(test["empty_30"].mean())},
        "best_iteration": model.best_iteration,
        "metrics": results,
        "calibration": [{"bin": str(r.p_model), "predicted": round(r.predicted, 3), "actual": round(r.actual, 3),
                         "n": int(r.n)} for r in calib.itertuples()],
        "importance": dict(sorted(((f, round(float(g / gain.sum()), 4)) for f, g in
                                   zip(model.feature_name(), gain, strict=True)), key=lambda kv: -kv[1])),
        "features": FEATURES, "horizon_minutes": HORIZON_MIN, "train_seconds": round(time.perf_counter() - start, 1),
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    model.save_model(str(out_dir / "empty30.txt"), num_iteration=model.best_iteration)
    (out_dir / "station_codes.json").write_text(json.dumps(codes))
    (out_dir / "model.json").write_text(json.dumps(meta, indent=2))
    m = results["model"]
    log(f"examples {len(data):,} ({meta['data']['positive_rate_test']:.1%} positive in test) | model AP "
        f"{m['average_precision']:.3f}, P@20 {m['precision_at_20']:.3f} | fewest-bikes AP "
        f"{results['rule_fewest_bikes']['average_precision']:.3f} | trend AP {results['trend_30min']['average_precision']:.3f}")
    return meta
