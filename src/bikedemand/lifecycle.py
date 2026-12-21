"""Train, evaluate, gate, promote, monitor: the monthly model lifecycle.

For each new month M of data:

1. Monitor the champion on M, a month it has never seen: error, and drift of
   M's features against the champion's training data.
2. Train a challenger on the TRAIN_MONTHS (12) months before M and score it on M.
3. Gate: the challenger replaces the champion only if it beats the champion
   on M by at least PROMOTE_MARGIN, and beats the seasonal-naive baseline.
   Both models are scored on the same unseen month, so it's a fair fight.

The model registered is exactly the one that was evaluated; nothing is refit
after the gate. `replay` runs this for the last N months in order, which
doubles as a rolling-origin backtest.
"""

from __future__ import annotations

import json
import tempfile
from dataclasses import dataclass
from pathlib import Path

import duckdb
import mlflow
import mlflow.lightgbm
import pandas as pd
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

from . import features as F
from . import modeling as M
from .config import MODEL_NAME, TARGETS, Paths

# A full year, so every model has seen winter and the holidays. With 6 months,
# November error was 7% higher and forecasts 18% too high (results/train-window-6m).
TRAIN_MONTHS = 12
PROMOTE_MARGIN = 0.01  # challenger WAPE must be at least 1% (relative) lower
RETRAIN_WAPE_RATIO = 1.2  # monitoring flags the champion if its error grows 20% past its own test error
RETRAIN_PSI = 0.25
EXPERIMENT = "bike-demand"


@dataclass
class MonthResult:
    target: str
    month: str
    challenger: dict
    baselines: dict
    champion: dict | None
    psi: dict | None
    promoted: bool
    reason: str
    version: str


def setup_mlflow(p: Paths) -> MlflowClient:
    p.ensure()
    mlflow.set_tracking_uri(p.mlflow_uri)
    if mlflow.get_experiment_by_name(EXPERIMENT) is None:
        mlflow.create_experiment(EXPERIMENT, artifact_location=p.artifacts.as_uri())
    mlflow.set_experiment(EXPERIMENT)
    return MlflowClient()


def months_in_gold(con: duckdb.DuckDBPyConnection) -> list[str]:
    """Complete months in gold (the last month counts only if it reaches its final day)."""
    rows = con.execute("""
        SELECT strftime(date_trunc('month', hour), '%Y%m') AS m, max(hour) AS last_hour
        FROM gold.station_hour GROUP BY 1 ORDER BY 1""").fetchall()
    return [m for m, last_hour in rows if (pd.Timestamp(last_hour) + pd.Timedelta(hours=1)).day == 1]


def month_start(m: str) -> pd.Timestamp:
    return pd.Timestamp(f"{m[:4]}-{m[4:]}-01")


def load_features(con: duckdb.DuckDBPyConnection, target: str, first: str, last: str) -> pd.DataFrame:
    start, end = month_start(first), month_start(last) + pd.offsets.MonthBegin(1)
    df = F.build(con, F.history_spine(con, str(start), str(end)), target)
    df["month"] = df["month"].astype(int)
    return df


def champion(client: MlflowClient, target: str):
    try:
        return client.get_model_version_by_alias(MODEL_NAME[target], "champion")
    except MlflowException:
        return None


def evaluate(pred, df: pd.DataFrame) -> dict:
    return M.metrics(df["target"].to_numpy(), pred, df["hour_of_day"], df["day_of_week"])


def run_month(client: MlflowClient, feats: pd.DataFrame, target: str, month: str, train_months: int = TRAIN_MONTHS,
              log=print, lineage: dict | None = None) -> MonthResult:
    test_start = month_start(month)
    test_end = test_start + pd.offsets.MonthBegin(1)
    train_start = test_start - pd.DateOffset(months=train_months)
    test = feats[(feats.hour >= test_start) & (feats.hour < test_end)]
    # Station hours with no history at all (the station is days old) can't be forecast from history.
    train = feats[(feats.hour >= train_start) & (feats.hour < test_start)]
    if len(test) == 0 or len(train) == 0:
        raise ValueError(f"{target} {month}: no train or test rows")

    base = {name: M.metrics(test["target"], p, test["hour_of_day"], test["day_of_week"])
            for name, p in M.baselines(test).items()}

    # 1. the champion, on a month it hasn't seen
    champ = champion(client, target)
    champ_metrics = drift = None
    if champ is not None:
        champ_model = mlflow.lightgbm.load_model(f"models:/{MODEL_NAME[target]}@champion")
        champ_metrics = evaluate(M.predict(champ_model, test), test)
        ref = json.loads(Path(client.download_artifacts(champ.run_id, "reference_profile.json",
                                                        tempfile.mkdtemp())).read_text())
        drift = M.psi(ref, test)

    # 2. the challenger
    with mlflow.start_run(run_name=f"{target}-{month}") as run:
        model, info = M.fit(train)
        chall = evaluate(M.predict(model, test), test)
        mlflow.log_params({**{k: v for k, v in M.PARAMS.items() if k != "verbose"}, "target": target,
                           "train_start": str(train_start.date()), "train_end": str(test_start.date()),
                           "test_month": month, "train_months": train_months, **info})
        mlflow.set_tags(lineage or {})  # git_sha, data_fingerprint: which code and which source files
        mlflow.log_metrics({f"test_{k}": v for k, v in chall.items()})
        for name, m in base.items():
            mlflow.log_metrics({f"baseline_{name}_{k}": v for k, v in m.items()})
        if champ_metrics and drift is not None:
            mlflow.log_metrics({f"champion_{k}": v for k, v in champ_metrics.items()})
            mlflow.log_metrics({f"psi_{k}": v for k, v in drift.items()})
        mlflow.log_text(M.dumps(M.profile(train)), "reference_profile.json")
        mlflow.log_text(M.dumps(M.importance(model)), "feature_importance.json")
        mlflow.lightgbm.log_model(model, "model", input_example=test[F.FEATURES].head(3),
                                  registered_model_name=MODEL_NAME[target])
        version = client.search_model_versions(f"run_id = '{run.info.run_id}'")[0].version

        # 3. the gate
        beats_naive = chall["wape"] < base["seasonal_naive"]["wape"]
        if not beats_naive:
            promoted, reason = False, "worse than the seasonal-naive baseline"
        elif champ_metrics is None:
            promoted, reason = True, "first model"
        elif chall["wape"] <= champ_metrics["wape"] * (1 - PROMOTE_MARGIN):
            promoted = True
            reason = f"WAPE {chall['wape']:.4f} vs champion {champ_metrics['wape']:.4f}"
        else:
            promoted = False
            reason = f"not 1% better than the champion (WAPE {chall['wape']:.4f} vs {champ_metrics['wape']:.4f})"
        if promoted:
            client.set_registered_model_alias(MODEL_NAME[target], "champion", version)
        client.set_model_version_tag(MODEL_NAME[target], version, "gate", "promoted" if promoted else "rejected")
        client.set_model_version_tag(MODEL_NAME[target], version, "gate_reason", reason)
        client.set_model_version_tag(MODEL_NAME[target], version, "test_wape", f"{chall['wape']:.4f}")
        mlflow.set_tags({"gate": "promoted" if promoted else "rejected", "gate_reason": reason})
    log(f"{target} {month}: challenger v{version} WAPE {chall['wape']:.3f} | seasonal naive "
        f"{base['seasonal_naive']['wape']:.3f} | champion {champ_metrics['wape'] if champ_metrics else float('nan'):.3f}"
        f" -> {'PROMOTED' if promoted else 'kept champion'} ({reason})")
    return MonthResult(target, month, chall, base, champ_metrics, drift, promoted, reason, version)


def replay(p: Paths, last: int, targets=TARGETS, train_months: int = TRAIN_MONTHS, log=print) -> list[dict]:
    """Run the lifecycle for each of the last `last` complete months, oldest first."""
    from .lineage import data_fingerprint, git_sha

    client = setup_mlflow(p)
    lineage = {"git_sha": git_sha(), "data_fingerprint": data_fingerprint(p)}
    con = duckdb.connect(str(p.warehouse), read_only=True)
    months = months_in_gold(con)
    need = train_months + last
    if len(months) < need + 1:  # +1: the first month only feeds the lag features
        raise ValueError(f"need {need + 1} complete months, have {len(months)}: {months}")
    test_months = months[-last:]
    rows = []
    for target in targets:
        feats = load_features(con, target, months[-need], months[-1])
        for month in test_months:
            champ_before = champion(client, target)
            r = run_month(client, feats, target, month, train_months, log, lineage)
            # monitoring flags are judged against the champion as it was before the gate
            flags = {}
            if champ_before is not None and r.psi is not None and r.champion is not None:
                own = float(champ_before.tags.get("test_wape", "nan"))
                flags = {"max_psi": max(r.psi.values()),
                         "drifted_features": [k for k, v in r.psi.items() if v > RETRAIN_PSI],
                         "champion_wape_vs_own_test": r.champion["wape"] / own if own == own else None,
                         "champion_version": champ_before.version}
                flags["retrain_flag"] = bool(flags["drifted_features"]) or (
                    (flags["champion_wape_vs_own_test"] or 0) > RETRAIN_WAPE_RATIO)
            rows.append({"target": target, "month": month, "version": r.version, "challenger": r.challenger,
                         "baselines": r.baselines, "champion": r.champion, "psi": r.psi,
                         "monitoring": flags, "promoted": r.promoted, "reason": r.reason})
    return rows
