# Web Analytics Pipeline: Sessionization, Funnel and KPIs on BigQuery

Turns raw event-level GA4 data into sessions, a strict ordered purchase funnel, and headline KPIs, using SQL (dbt) on BigQuery. Sessionization is built from scratch with window functions and validated against GA4's own session IDs. A small Go tool ingests the data day by day and checks it against the source, and a Python report flags unusual days.

## Status

| Piece | Status |
|---|---|
| Sessionization (30-minute inactivity rule) | Done, validated against GA4 |
| `sessions` mart, strict funnel, daily KPIs | Done, tested |
| Daily trend report (day-over-day change, anomaly flags, charts) | Done |
| Go ingestion: `replay` (idempotent, concurrent, with retries) and `check` (row counts and schema vs source) | Done, run on December 2020 |
| `customers` table and revenue | Done, tested |
| Retention cohorts (daily, new visitors only) | Done, tested |
| Go `load` with a Cloud Storage landing zone | Planned (creating a bucket needs billing enabled) |
| Orchestration, incremental models, CI/CD | Planned |

## Data

Source: the public sample `bigquery-public-data.ga4_obfuscated_sample_ecommerce`, a GA4 event export from the Google Merchandise Store covering 2020-11-01 to 2021-01-31. Each row is one event.

The Go tool copies each day's table into your own `raw` dataset, and dbt reads from there, so the source can later be swapped for a real feed by changing one file.

**Caveat:** the data is obfuscated (some fields hold placeholder values), so the numbers below show that the pipeline works, not how a real business performs. Development runs use December 2020 only (configurable with the `start_date` and `end_date` dbt variables).

## Models

```
raw.events_YYYYMMDD (daily tables copied by the Go tool)
  -> stg_events                 clean columns, nested event_params flattened   (view)
  -> int_events_sessionized     session_id from a 30-minute inactivity rule    (table)
  -> int_session_funnel         in-order timestamp of each funnel step         (table)
  -> sessions                   one row per session                            (table)
  -> funnel_daily               strict funnel by date and device               (table)
  -> kpi_daily                  loose KPIs by date and device                  (table)
  -> kpi_daily_changes          day-over-day change and anomaly flags          (table)
  -> customers                  one row per visitor, from sessions              (table)
  -> int_new_visitors           visitors whose first session has first_visit    (table)
  -> retention_cohorts          daily cohorts, active on exactly day N          (table)
```

Sessionization uses `LAG()` to find the gap since a user's previous event, flags gaps over 1,800 seconds as new sessions, and numbers sessions with a running `SUM()` of the flags.

## Validation against GA4

Compared my sessions with GA4's (`user_pseudo_id` plus `ga_session_id`), December 2020:

| Measure | Result |
|---|---|
| GA4 sessions reproduced intact | 99.96% (133,309 of 133,368) |
| My sessions that map to exactly one GA4 session | 98.72% (130,027 of 131,719) |
| Agreement with GA4 on gaps over 30 minutes | 99.82% |

Almost all disagreement is my model merging sessions that GA4 split, not the reverse. GA4's split rate rises gradually with the gap length and jumps only past 30 minutes, so a shorter GA4 timeout does not explain it. The cause of the remaining ~1.3% is not yet identified. A `user_engagement`-excluded variant was also tested; including those events gave a slightly better GA4 match and is the default.

## Results (December 2020)

| Metric | Value | Definition |
|---|---|---|
| Sessions | 131,719 | 30-minute inactivity rule |
| Bounce rate | 51.9% | Sessions with exactly one `page_view` event |
| Add-to-cart rate | 6.4% | Sessions with an `add_to_cart` event |
| Checkout rate | 3.3% | Sessions with a `begin_checkout` event |
| Conversion rate | 1.6% | Sessions with a `purchase` event |

Strict ordered funnel (a session counts at a step only if it reached every earlier step in order, starting from `view_item`):

| Step | Sessions | % of previous step | % of all sessions |
|---|---|---|---|
| All sessions | 131,719 | n/a | 100% |
| View item | 27,779 | 21.1% | 21.1% |
| Add to cart | 8,395 | 30.2% | 6.4% |
| Begin checkout | 3,009 | 35.8% | 2.3% |
| Add shipping info | 1,757 | 58.4% | 1.3% |
| Add payment info | 1,367 | 77.8% | 1.0% |
| Purchase | 1,010 | 73.9% | 0.8% |

![Strict funnel](docs/img/funnel.png)

![Daily KPIs](docs/img/daily_trend.png)

![dbt lineage graph](docs/img/lineage.png)

## Ingestion (Go)

`ingest/` holds a small command-line tool with three commands:

- **`replay`** copies each day's GA4 table from the public dataset into `raw` with `CREATE OR REPLACE TABLE ... AS SELECT *`, so running a day twice replaces it and never duplicates rows. It processes a date range concurrently, retries failed days with backoff, and reports bytes scanned per day. One failed day does not stop the others.
- **`check`** compares each copied day with its source table: the table exists, is not empty, and has the same row count and the same schema, including nested fields. It reads table metadata only (no data scanned) and exits non-zero if any day fails, so a scheduler can alert on it.

**Demo: break, detect, repair.** I deleted `raw.events_20201216` and ran `check` over December:

```
2020-12-15  ok  rows=72774
2020-12-16  FAILED
    - table is missing from the destination dataset
2020-12-17  ok  rows=63887
...
done: 30 ok, 1 failed
```

Then `replay --from 2020-12-16` rebuilt it (`2020-12-16  ok  attempts=1  bytes=64196603`, the same bytes scanned as the original copy), and `check` reported `done: 31 ok, 0 failed` with 67,497 rows for that day.

- **`freshness`** lists the daily tables in `raw` and fails if the newest day is earlier than `--expect-through` (a date, or `yesterday`) or if a day between the oldest and newest tables is missing. It covers the case `check` cannot: a feed that quietly stopped. Metadata only, no data scanned.

Example, asking for data through 2021-01-05 when `raw` only holds December:

```
31 daily table(s) in my-project.raw, 2020-12-01 to 2020-12-31
STALE: latest day is 2020-12-31, expected through 2021-01-05 (5 day(s) behind)
exit status 1
```

The BigQuery client is isolated in one package, so the rest of the logic is unit-tested with fakes. A known simplification: `replay` retries permanent errors as well as transient ones.

### Example: catching and repairing a missing day

I deleted one day's table from `raw` to test the checker. `check` flagged it, `replay` restored just that day, and a second `check` came back clean (output trimmed):

```
$ go run ./cmd/pipeline check --from 2020-12-01 --to 2020-12-31
...
2020-12-15  ok  rows=72774
2020-12-16  FAILED
    - table is missing from the destination dataset
2020-12-17  ok  rows=63887
...
done: 30 ok, 1 failed

$ go run ./cmd/pipeline replay --from 2020-12-16
copying 1 day(s) from bigquery-public-data.ga4_obfuscated_sample_ecommerce into <project>.raw
2020-12-16  ok  attempts=1  bytes=64196603  took=4.794s
done: 1 ok, 0 failed, 64196603 bytes processed

$ go run ./cmd/pipeline check --from 2020-12-01 --to 2020-12-31
...
2020-12-16  ok  rows=67497
...
done: 31 ok, 0 failed
```

## Daily trend report

`kpi_daily_changes` (dbt) computes each KPI's change from the previous day and a z-score against the previous 7 days; `analysis/daily_trend_report.py` turns it into `reports/flagged_days.md`, CSVs, and the charts above. The default flag threshold (|z| >= 3.5) was chosen by simulating pure noise: a cutoff of 2.5 would flag about 7 ordinary day/metric pairs a month, 3.5 about 2. The method flags sudden moves, not gradual drift.

## Customers and revenue

`customers` has one row per visitor and `int_purchases` one row per order. Visitors are browser/device identifiers (`user_pseudo_id`), not people, and everything covers December 2020 only.

| Measure | Value |
|---|---|
| Visitors | 104,315 |
| Repeat visitors (more than one session) | 15,915 (15.3%) |
| Visitors who purchased | 1,975 (1.9%) |
| Orders | 2,404 (from 2,434 purchase events; 28 orders had duplicate events) |
| Revenue | $158,726 |
| Average order value | $68.71 (over the 2,310 orders that report revenue) |

Furthest stage reached by visitors: no item views 78.0%, viewed items only 14.5%, added to cart without buying 3.8%, reached checkout without buying 1.8%, purchased 1.9%.

## Retention

`retention_cohorts` groups new visitors by the date of their first session and counts who came back on exactly day N. A visitor is "new" if their first session in December contains a `first_visit` event: 96,768 of 104,315 visitors (92.8%). Only 4 visitors have a `first_visit` event outside their first session. Cells that have not happened yet are left out, so a late cohort never shows a false 0%. Pooled across cohorts (counts summed, then divided):

| Day | Cohorts observed | New visitors | Returned | Retention |
|---|---|---|---|---|
| 0 | 31 | 96,768 | 96,768 | 100% (by construction) |
| 1 | 30 | 94,665 | 3,763 | 4.0% |
| 3 | 28 | 89,509 | 902 | 1.0% |
| 7 | 24 | 80,341 | 469 | 0.6% |
| 14 | 17 | 61,040 | 160 | 0.3% |
| 21 | 10 | 35,822 | 37 | 0.1% |
| 28 | 3 | 9,999 | 6 | 0.06% |

![Retention curve](docs/img/retention.png)

Day 28 rests on 3 cohorts and 6 returning visitors, so it is not reliable (drawn dashed in the chart). Retention is low partly because visitors are devices, not people: someone returning on another device or after clearing cookies counts as a new visitor.

## Known limitations

- **The strict funnel undercounts purchases.** It includes 1,010 of the 2,112 sessions with a purchase event. Of the 1,102 excluded, 579 have all checkout events but not in a valid order (cause not investigated) and 522 have no `add_to_cart` in the session (27% of those had one in an earlier session, which is a lower bound because the data starts on December 1). The funnel is reliable for step-to-step drop-off, not for total purchases.
- **Bounce counts `page_view` events, not distinct pages**, so a reload counts as a second view.
- **Bounce rate is not comparable across Dec 28-29.** Page views per session jump from about 2.35 (Dec 27) to about 3.3-3.5 (Dec 29-31) while `scroll` and `user_engagement` per session barely move, and the share of one-page-view sessions falls from about 67% (Dec 27) to about 6% (Dec 29-31), with total sessions flat. Same-URL repeats within 2 seconds rise from about 10 a day to 400-500, but that explains only about 13% of the extra page views. The rest is spread across nearly every page (roughly 1.6x to 2.7x more page views than Dec 27, against 1.3x more sessions), so no single page or element is responsible. The cause (a tracking change is suspected) cannot be determined from this data. Bounce rate is 55.6% for Dec 1-27 and 17.0% for Dec 28-31, against 51.9% for the whole month, so read the month figure as a blend of two measurements.
- **Orders and revenue.** 94 orders have no `transaction_id` and 94 report zero revenue; the matching counts suggest they are the same incomplete events, but that is not confirmed. They are kept as orders with zero revenue. A few purchase sessions (3 of 2,112) share a transaction with another visitor and so are credited to only one.
- **`first_touch_source` / `first_touch_medium` in `sessions`** come from GA4 `traffic_source` fields, which I believe hold the user's first-touch source, not the session's. Verify before reporting on them.
- Only one month is loaded, so retention has a short window (28 days at most, and few cohorts at the long end). Retention is "active on exactly day N", not "on or after", and dates are UTC.

## Run it

Requires a Google Cloud project with BigQuery, the gcloud CLI, Go, and Python (built with 3.8). Create two empty BigQuery datasets in the US location first: `raw` and `analytics_dev`.

```bash
gcloud auth application-default login

# 1. Ingest December 2020 into the raw dataset, then verify it
cd ingest
go mod tidy
go test ./internal/dates ./internal/replay ./internal/check
GCP_PROJECT=<project-id> go run ./cmd/pipeline replay --from 2020-12-01 --to 2020-12-31
GCP_PROJECT=<project-id> go run ./cmd/pipeline check  --from 2020-12-01 --to 2020-12-31

# 2. Build the models and tests
cd ..
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cd analytics
# create ~/.dbt/profiles.yml: BigQuery, oauth, your project ID,
# dataset analytics_dev, location US
# point models/staging/ga4/_ga4__sources.yml at your project and the raw dataset
dbt debug
dbt build

# 3. Optional: the daily trend report (use a separate virtualenv; see analysis/requirements.txt)
cd ..
GCP_PROJECT=<project-id> python analysis/daily_trend_report.py
```

Widen the date range with `dbt build --vars '{start_date: "20201101", end_date: "20210131"}'`. Exploration and validation queries live in `analytics/analyses/`; run one with `dbt show --select <name>`.

## Repo layout

```
analytics/                  dbt project
  models/staging/ga4/       source declaration, stg_events
  models/intermediate/      sessionization, funnel timestamps
  models/marts/             sessions, funnel_daily, kpi_daily, kpi_daily_changes, customers, retention_cohorts
  analyses/                 validation and exploration queries
  tests/                    singular data tests
ingest/                     Go tool: replay and check
analysis/                   Python report (daily trends, funnel chart)
reports/                    generated report output
docs/                       working notes, decisions, images
```

## Roadmap

1. Go: a Cloud Storage landing zone with a `load` command (needs billing for the bucket).
2. Orchestration (Dagster or Airflow), incremental sessionization that handles sessions crossing batch boundaries, and CI with GitHub Actions.
3. Find the cause of the Dec 28-29 bounce-rate shift.
