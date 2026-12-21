"""Results of a pipeline run: JSON for the record, markdown tables and charts for the README."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import mlflow.lightgbm  # noqa: E402
import pandas as pd  # noqa: E402

from . import features as F  # noqa: E402
from . import modeling as M  # noqa: E402
from .config import MODEL_NAME, Paths  # noqa: E402

INK, MUTED, ACCENT, ACCENT2, GRID = "#1f2328", "#8b949e", "#0969da", "#bf8700", "#eaeef2"


def _style(ax, title: str) -> None:
    ax.set_title(title, loc="left", fontsize=11, color=INK, pad=10)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(MUTED)
    ax.tick_params(colors=INK, labelsize=9)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def data_summary(con: duckdb.DuckDBPyConnection) -> dict:
    q = lambda sql: con.execute(sql).fetchone()  # noqa: E731
    bronze, = q("SELECT count(*) FROM staging.stg_trips")
    silver, = q("SELECT count(*) FROM silver.trips")
    quarantined, = q("SELECT count(*) FROM silver.trips_quarantine")
    dockless, = q("SELECT count(*) FROM silver.trips WHERE start_station_id IS NULL")
    reasons = con.execute("""SELECT r, count(*) n FROM (SELECT unnest(rules_broken) r FROM silver.trips_quarantine)
                             GROUP BY r ORDER BY n DESC""").fetchall()
    stations, regions = q("SELECT count(*), count(DISTINCT region) FROM silver.stations")
    versions, = q("SELECT count(*) FROM silver.dim_station WHERE version > 1")
    sh_rows, first, last = q("SELECT count(*), min(hour), max(hour) FROM gold.station_hour")
    months = [r[0] for r in con.execute("SELECT DISTINCT source_month FROM silver.trips ORDER BY 1").fetchall()]
    return {"months": months, "bronze_rows": bronze, "silver_trips": silver, "quarantined": quarantined,
            "quarantine_reasons": dict(reasons), "dockless_trips": dockless, "stations": stations,
            "regions": regions, "renamed_station_versions": versions, "station_hour_rows": sh_rows,
            "first_hour": str(first), "last_hour": str(last)}


def write(p: Paths, rows: list[dict], out: Path) -> dict:
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(p.warehouse), read_only=True)
    summary = {"data": data_summary(con), "lifecycle": rows}
    (out / "lifecycle.json").write_text(json.dumps(summary, indent=2, default=str))

    # chart 1: error per test month, model vs baselines
    targets = [t for t in ("departures", "arrivals") if any(r["target"] == t for r in rows)]
    fig, axes = plt.subplots(1, len(targets), figsize=(5.2 * len(targets), 3.4), squeeze=False)
    for ax, t in zip(axes[0], targets, strict=True):
        rs = [r for r in rows if r["target"] == t]
        months = [r["month"] for r in rs]
        x = range(len(months))
        w = 0.27
        ax.bar([i - w for i in x], [r["baselines"]["seasonal_naive"]["wape"] for r in rs], w, color=GRID,
               edgecolor=MUTED, label="same hour last week")
        ax.bar(list(x), [r["baselines"]["same_hour_4w"]["wape"] for r in rs], w, color=MUTED, label="4-week same-hour mean")
        ax.bar([i + w for i in x], [r["challenger"]["wape"] for r in rs], w, color=ACCENT, label="LightGBM")
        for i, r in enumerate(rs):
            ax.text(i + w, r["challenger"]["wape"] + 0.01, f"{r['challenger']['wape']:.2f}", ha="center", fontsize=8,
                    color=INK)
        ax.set_xticks(list(x), [f"{m[:4]}-{m[4:]}" for m in months])
        ax.set_ylabel("WAPE (lower is better)", fontsize=9, color=INK)
        _style(ax, f"{t.capitalize()}: error on each unseen month")
    handles, labels = axes[0][0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=3, frameon=False, fontsize=8)
    fig.tight_layout(rect=(0, 0.07, 1, 1))
    fig.savefig(out / "wape_by_month.png", dpi=150)
    plt.close(fig)

    # chart 2: one busy station, last week of the last test month, forecast vs actual
    last = max(r["month"] for r in rows)
    start = pd.Timestamp(f"{last[:4]}-{last[4:]}-01") + pd.offsets.MonthEnd(0) - pd.Timedelta(days=6)
    station = con.execute(f"""SELECT station_id FROM gold.station_hour WHERE strftime(hour, '%Y%m') = '{last}'
                              GROUP BY 1 ORDER BY sum(departures) DESC LIMIT 1""").fetchone()[0]
    name = con.execute("SELECT station_name FROM silver.stations WHERE station_id = ?", [station]).fetchone()[0]
    con2 = duckdb.connect(str(p.warehouse), read_only=True)
    con2.execute(f"""CREATE TEMP TABLE spine AS SELECT station_id, hour FROM gold.station_hour
                     WHERE station_id = '{station}' AND hour >= TIMESTAMP '{start}'
                       AND hour < TIMESTAMP '{start + pd.Timedelta(days=7)}'""")
    df = F.build(con2, "spine", "departures")
    version = next(r["version"] for r in rows if r["target"] == "departures" and r["month"] == last)
    model = mlflow.lightgbm.load_model(f"models:/{MODEL_NAME['departures']}/{version}")
    df["pred"] = M.predict(model, df)
    fig, ax = plt.subplots(figsize=(10, 3.2))
    ax.plot(df["hour"], df["target"], color=MUTED, linewidth=1.2, label="actual")
    ax.plot(df["hour"], df["pred"], color=ACCENT, linewidth=1.6, label="forecast (made 24 h ahead)")
    ax.set_ylabel("departures per hour", fontsize=9, color=INK)
    _style(ax, f"{name}: departures, {start:%b %d} to {start + pd.Timedelta(days=6):%b %d}")
    ax.legend(frameon=False, fontsize=8, loc="upper left")
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(out / "busiest_station_week.png", dpi=150)
    plt.close(fig)

    # chart 3: feature importance of the latest departures model
    imp = M.importance(model)
    fig, ax = plt.subplots(figsize=(6, 4))
    names = list(imp)[:12][::-1]
    ax.barh(names, [imp[n] for n in names], color=ACCENT)
    _style(ax, "What the departures model relies on (share of gain)")
    ax.grid(axis="x", color=GRID)
    ax.grid(axis="y", visible=False)
    fig.tight_layout()
    fig.savefig(out / "feature_importance.png", dpi=150)
    plt.close(fig)

    summary["chart_station"] = {"station_id": station, "station_name": name}
    (out / "lifecycle.json").write_text(json.dumps(summary, indent=2, default=str))
    return summary


def markdown(summary: dict) -> str:
    d = summary["data"]
    lines = [
        f"Data: {len(d['months'])} months ({d['months'][0]} to {d['months'][-1]}), "
        f"{d['bronze_rows']:,} raw rows, {d['silver_trips']:,} valid trips, {d['quarantined']:,} quarantined "
        f"({', '.join(f'{k} {v:,}' for k, v in d['quarantine_reasons'].items())}), {d['stations']} stations, "
        f"{d['station_hour_rows']:,} station-hours.",
        "",
        "| target | test month | LightGBM WAPE | same hour last week | 4-week same-hour mean | weekday peaks WAPE | "
        "champion before | gate |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for r in summary["lifecycle"]:
        champ = f"{r['champion']['wape']:.3f}" if r["champion"] else "-"
        lines.append(
            f"| {r['target']} | {r['month'][:4]}-{r['month'][4:]} | **{r['challenger']['wape']:.3f}** | "
            f"{r['baselines']['seasonal_naive']['wape']:.3f} | {r['baselines']['same_hour_4w']['wape']:.3f} | "
            f"{r['challenger'].get('wape_weekday_peaks', float('nan')):.3f} | {champ} | "
            f"{'promoted' if r['promoted'] else 'rejected'}: {r['reason']} |")
    return "\n".join(lines)
