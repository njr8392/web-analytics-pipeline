#!/usr/bin/env python3
"""Build the daily trend report and charts from the BigQuery marts.

Reads:
    <project>.<dataset>.kpi_daily_changes   (day-over-day changes and anomaly flags)
    <project>.<dataset>.funnel_daily        (strict ordered funnel counts)

Writes:
    reports/daily_kpi_trend.csv   every day, every metric, with changes and z-scores
    reports/flagged_days.csv      only the flagged day/metric pairs, biggest |z| first
    reports/flagged_days.md       the same list as a readable table
    docs/img/daily_trend.png      five small charts, flagged days marked in red
    docs/img/funnel.png           strict funnel for the whole loaded date range

Run (uses your gcloud application-default credentials; no key files):
    GCP_PROJECT=<your-project-id> python analysis/daily_trend_report.py
"""

import argparse
import os
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # draw to files, no display needed
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, PercentFormatter
import pandas as pd

# metric column -> (chart title, is it a rate?)
METRICS = {
    "sessions": ("Sessions", False),
    "bounce_rate": ("Bounce rate", True),
    "add_to_cart_rate": ("Add-to-cart rate", True),
    "checkout_rate": ("Checkout rate", True),
    "conversion_rate": ("Conversion rate", True),
}

FUNNEL_STEPS = [
    ("viewed_item", "View item"),
    ("added_to_cart", "Add to cart"),
    ("began_checkout", "Begin checkout"),
    ("added_shipping_info", "Add shipping info"),
    ("added_payment_info", "Add payment info"),
    ("purchased", "Purchase"),
]


def load_daily(client, project, dataset):
    sql = f"select * from `{project}.{dataset}.kpi_daily_changes` order by session_date"
    df = client.query(sql).to_dataframe()
    df["session_date"] = pd.to_datetime(df["session_date"])
    for m in METRICS:
        df[f"{m}_flagged"] = df[f"{m}_flagged"].fillna(False).astype(bool)
    return df


def load_funnel(client, project, dataset):
    sums = ", ".join(f"sum({col}) as {col}" for col, _ in FUNNEL_STEPS)
    sql = f"select sum(sessions) as sessions, {sums} from `{project}.{dataset}.funnel_daily`"
    return client.query(sql).to_dataframe()


def flagged_long(df):
    """One row per (day, metric) that was flagged, sorted by how extreme it is."""
    rows = []
    for m, (title, is_rate) in METRICS.items():
        sub = df[df[f"{m}_flagged"]]
        for _, r in sub.iterrows():
            rows.append(
                {
                    "session_date": r["session_date"].date(),
                    "metric": title,
                    "value": r[m],
                    "previous_day": r[f"{m}_prev_day"],
                    "change_vs_previous_day": r[f"{m}_dod_pct"],
                    "z_score": r[f"{m}_z"],
                }
            )
    out = pd.DataFrame(
        rows,
        columns=[
            "session_date",
            "metric",
            "value",
            "previous_day",
            "change_vs_previous_day",
            "z_score",
        ],
    )
    if not out.empty:
        out = out.reindex(out["z_score"].abs().sort_values(ascending=False).index)
    return out.reset_index(drop=True)


def _fmt_value(metric_title, x):
    if pd.isna(x):
        return ""
    if metric_title == "Sessions":
        return f"{x:,.0f}"
    return f"{x * 100:.2f}%"


def write_markdown(flagged, path, z_threshold_note):
    lines = [
        "# Days with unusual KPI movement",
        "",
        f"A day is listed when a metric is far from its previous-7-day baseline ({z_threshold_note}).",
        "This is a screening heuristic: check each flag against the calendar (holidays, outages)",
        "before treating it as a problem.",
        "",
    ]
    if flagged.empty:
        lines.append("No days were flagged.")
    else:
        lines += [
            "| Date | Metric | Value | Previous day | Change | z-score |",
            "|---|---|---|---|---|---|",
        ]
        for _, r in flagged.iterrows():
            change = "" if pd.isna(r["change_vs_previous_day"]) else f"{r['change_vs_previous_day'] * 100:+.1f}%"
            lines.append(
                f"| {r['session_date']} | {r['metric']} | {_fmt_value(r['metric'], r['value'])} "
                f"| {_fmt_value(r['metric'], r['previous_day'])} | {change} | {r['z_score']:+.2f} |"
            )
    Path(path).write_text("\n".join(lines) + "\n")


def plot_trend(df, path):
    fig, axes = plt.subplots(len(METRICS), 1, figsize=(10, 2.2 * len(METRICS)), sharex=True)
    for ax, (m, (title, is_rate)) in zip(axes, METRICS.items()):
        ax.plot(df["session_date"], df[m], color="#2b6cb0", linewidth=1.6)
        flagged = df[df[f"{m}_flagged"]]
        if not flagged.empty:
            ax.scatter(flagged["session_date"], flagged[m], color="#c53030", zorder=3, s=36)
        ax.set_title(title, loc="left", fontsize=10)
        if is_rate:
            ax.yaxis.set_major_formatter(PercentFormatter(1.0, decimals=1))
        else:
            ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))
        ax.grid(alpha=0.25)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
    fig.suptitle("Daily KPIs (red = unusual vs the previous 7 days)", fontsize=12, y=0.995)
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def plot_funnel(funnel, path):
    counts = [int(funnel.iloc[0][col]) for col, _ in FUNNEL_STEPS]
    labels = [label for _, label in FUNNEL_STEPS]
    total_sessions = int(funnel.iloc[0]["sessions"])

    fig, ax = plt.subplots(figsize=(9, 4.5))
    bars = ax.barh(labels, counts, color="#2b6cb0")
    ax.invert_yaxis()
    for i, (bar, n) in enumerate(zip(bars, counts)):
        text = f"{n:,}"
        if i > 0 and counts[i - 1]:
            text += f"  ({n / counts[i - 1] * 100:.1f}% of previous step)"
        ax.text(bar.get_width(), bar.get_y() + bar.get_height() / 2, "  " + text,
                va="center", fontsize=9)
    ax.set_xlim(0, max(counts) * 1.45)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.set_title(f"Strict ordered purchase funnel ({total_sessions:,} sessions)", loc="left")
    ax.set_xlabel("Sessions (each must have reached every earlier step, in order)")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("--project", default=os.environ.get("GCP_PROJECT") or os.environ.get("GOOGLE_CLOUD_PROJECT"))
    parser.add_argument("--dataset", default="analytics_dev")
    parser.add_argument("--reports-dir", default="reports")
    parser.add_argument("--img-dir", default="docs/img")
    args = parser.parse_args()

    if not args.project:
        sys.exit("Pass --project or set GCP_PROJECT to your Google Cloud project ID.")

    from google.cloud import bigquery  # imported here so the helpers can be tested without it

    client = bigquery.Client(project=args.project)
    reports_dir, img_dir = Path(args.reports_dir), Path(args.img_dir)
    reports_dir.mkdir(parents=True, exist_ok=True)
    img_dir.mkdir(parents=True, exist_ok=True)

    daily = load_daily(client, args.project, args.dataset)
    funnel = load_funnel(client, args.project, args.dataset)

    daily.to_csv(reports_dir / "daily_kpi_trend.csv", index=False)
    flagged = flagged_long(daily)
    flagged.to_csv(reports_dir / "flagged_days.csv", index=False)
    write_markdown(flagged, reports_dir / "flagged_days.md",
                   "|z| >= 3.5 by default; set with the anomaly_z dbt variable")
    plot_trend(daily, img_dir / "daily_trend.png")
    plot_funnel(funnel, img_dir / "funnel.png")

    print(f"{len(daily)} days, {len(flagged)} flagged day/metric pairs")
    print(f"Wrote {reports_dir}/ and {img_dir}/")


if __name__ == "__main__":
    main()
