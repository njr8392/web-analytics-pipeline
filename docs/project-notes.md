# Project Notes: Sessionization & Funnel/Retention Pipeline

Working notes for the project. Rough on purpose; clean up into `README.md` later.
Suggested repo location: `docs/project-notes.md` (or split into `data-notes.md` and `decisions.md`).

*Started: 2026-11-19*

---

## 1. Project goal

Build an end-to-end pipeline on raw event-level web analytics data that:

- Sessionizes events from scratch (30-minute inactivity rule) using SQL window functions
- Builds funnel conversion, cohort retention, and customer-level metrics
- Runs unattended: scheduled, tested, monitored, reproducible with one command
- Demonstrates SQL, Go, and Python skills in a form a reviewer can verify quickly

## 2. Planned architecture

```
Go `replay`  ->  Cloud Storage bucket  ->  Go `load`  ->  BigQuery raw tables
     ->  dbt (staging -> intermediate/sessionization -> marts, with tests)
     ->  Go `check` (freshness / row-count / schema checks)
     ->  Python analysis (A/B test, retention, etc.)
Scheduled by Dagster (or Airflow); built and tested via GitHub Actions.
```

**Language split**

| Layer | Language | Notes |
|---|---|---|
| Ingestion, replay, backfill, quality checks | Go | Idempotent loads, goroutine-based backfills |
| Transformations (staging, sessions, marts) | SQL via dbt | No Python written for dbt itself |
| Orchestration | Python | Thin DAGs that call the Go binary and `dbt build` |
| Analysis | Python | Notebook reading from marts |

## 3. Dataset notes

**Source:** `bigquery-public-data.ga4_obfuscated_sample_ecommerce` (Google Merchandise Store GA4 export)

- Date range: 2020-11-01 to 2021-01-31
- One table per day: `events_YYYYMMDD`; wildcard `events_*` reads all of them
- Roughly 92 daily tables and about 4.3M events (per a third-party walkthrough; confirm with my own count in Query 1)
- Each row is one event
- Data is **obfuscated**: some fields hold placeholder values (`<Other>`, `NULL`, `''`), and internal consistency is limited. Do not over-interpret business findings; say so in the README.
- `event_timestamp` is in **microseconds** since 1970 (use `TIMESTAMP_MICROS`)
- Most event details live in the repeated field `event_params` (key/value pairs); flatten with `UNNEST`. One walkthrough found 28 distinct keys on a single day.
- `user_pseudo_id` is the anonymous visitor ID and the link between events and customers
- GA4 normally includes a `ga_session_id` parameter. **To verify in the data.** Plan: do NOT use it to build sessions; use it as ground truth to validate my own sessionization and report the match rate.

### Event types: what they mean

*Based on general GA4 behavior; verify against the GA4 docs and my own data.*

Two kinds of events show up:

- **Intentional events**: record something the visitor did. Seen so far: `view_item`, `add_to_cart`, `view_search_results`. Expect others such as `begin_checkout` and `purchase` (confirm they appear).
- **Automatic measurement events**: collected by GA4 without any specific user action.
  - `page_view`: fires when a page loads (or the page changes in a single-page app). Carries page URL and title. Usually the most common event.
  - `user_engagement`: fires when a page was in the foreground and the visitor then leaves it (navigates away, closes the tab, or switches tabs). Carries `engagement_time_msec`, which GA4 uses to decide whether a session counts as "engaged". Several can fire in one visit, which is why there are so many.

**Implications for the pipeline**

- **Funnel:** use intentional events only (`view_item` -> `add_to_cart` -> `begin_checkout` -> `purchase`). Passive events would inflate top-of-funnel counts.
- **Sessionization (design decision to test):** `user_engagement` can fire after the visitor has stopped interacting, which may push a session's end later or bridge two visits that the 30-minute rule would otherwise split. Plan: build sessions both with and without `user_engagement` events, compare each against `ga_session_id`, and record which matches better in the decisions log.
- **Time on site:** sum `engagement_time_msec` rather than using session end minus session start.

### Reading nested `event_params` (UNNEST)

Each event row has an `event_params` column holding a *list* of key/value pairs, not a single value. A list inside a cell can't be filtered directly, so `UNNEST(event_params)` turns it into rows, and `AS ep` gives those rows an alias (a nickname; `ep` just means "event param" and could be called anything). Then `ep.key` is the parameter name and `ep.value.<type>_value` is the value.

Values sit in different fields by type: `string_value` for text, `int_value` for whole numbers, and so on. Check which one each parameter uses.

Exploration query (joins one parameter onto each event; `LEFT JOIN` keeps events that lack it):

```sql
SELECT
  event_name,
  COUNT(*) AS events,
  COUNTIF(ep.key = 'engagement_time_msec') AS with_engagement_time
FROM `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_20201201`
LEFT JOIN UNNEST(event_params) AS ep ON ep.key = 'engagement_time_msec'
GROUP BY 1
ORDER BY 2 DESC
```

Pattern for `stg_events` (one value per event, no row multiplication; repeat per parameter):

```sql
(SELECT value.int_value
 FROM UNNEST(event_params)
 WHERE key = 'engagement_time_msec') AS engagement_time_msec
```

### My observations from the exploratory queries

*Fill these in from what you saw. I did not see your results, so I have left them blank rather than guess.*

- Query 1 (totals): events = ____ , users = ____ , days = ____
- Query 2 (event types, Dec 1-7, 2020): lots of `page_view` and `user_engagement`; standard ecommerce events also present (`view_item`, `add_to_cart`, `view_search_results`). Top events with counts = ____
- Query 3 (one buyer's journey): number of events = ____ ; largest gap between events = ____ ; anything surprising = ____
- Query 4 (event_params keys): keys that look useful for sessions/pages/devices = ____

## 4. Decisions log

Format: date, decision, why, alternatives considered.

**2026-11-19: Use BigQuery free tier (billing enabled) rather than the sandbox**
- Both give 10 GB active storage and 1 TB of query processing per month.
- Sandbox tables/partitions expire after 60 days, and some features (DML, streaming, Data Transfer Service) were listed as unavailable in an older Google post. Re-check current docs. dbt incremental models and partitioned loads may need them.
- Mitigation: set a budget alert in Google Cloud Billing; set `maximum_bytes_billed` in the dbt profile.

**2026-11-19: Keep everything in the US location**
- The public dataset is in the US; BigQuery cannot join across regions, and load jobs need compatible bucket/dataset locations.

**2026-11-19: Install dbt Core via `pip install dbt-bigquery` (not Fusion / dbt Core 2.0)**
- Fusion / v2 is a Rust binary with no Python runtime, but BigQuery support was described as preview with some unsupported configs, and most tutorials assume the Python version.
- Revisit later if there's a reason to switch.

**2026-11-19: Go for the data engineering layer, Python kept small**
- I know Go well; it is a strong fit for idempotent ingestion, backfills with concurrency, and quality checks, and official Go client libraries exist for BigQuery and Cloud Storage.
- Python stays for orchestration (Dagster/Airflow are Python-first) and statistical analysis (Go's ecosystem is weak there).
- Tradeoff: some hiring managers scan for Python; the Python analysis piece and orchestration cover that.

**2026-11-19: Layered dbt structure**
- `staging` (one model per source, light cleanup), `intermediate` (sessionization), `marts` (sessions, customers, orders, funnel_daily, retention_cohorts).
- Reason: logic lives in one place; changing the session window from 30 to 20 minutes is a one-line change.

**2026-11-19: Develop on a small date range first**
- Limit to December 2020 (via a dbt variable) while building, widen later. BigQuery bills on bytes scanned, so `LIMIT` does not reduce cost; filter on `_TABLE_SUFFIX` and select only needed columns.

**2026-11-20: Sessionize from scratch with a 30-minute inactivity rule (`int_events_sessionized`)**
- Method: `lag()` finds the gap since the user's previous event; a flag marks gaps over 1,800 seconds (or a first event); a running `sum()` of the flags numbers each user's sessions. `session_id` = `user_pseudo_id` + session number.
- Gap measured in seconds, not minutes, because minute-level `timestamp_diff` truncates (a 30.5-minute gap would count as 30 and not split).
- `event_name` is a tiebreaker in the ordering so events with identical timestamps sort deterministically.
- Experiment switch: `--vars '{exclude_user_engagement: true}'` rebuilds the view without `user_engagement` events, to test whether those passive events bridge or extend sessions.

**2026-11-21: Keep `user_engagement` events in sessionization (Variant A is the default)**
- Compared both variants against GA4's own session IDs (Dec 2020 dev range). See the validation section below for the full table.
- Including them reproduces 99.96% of GA4 sessions intact (vs 99.87%) and covers all 133,368 GA4 sessions (vs 133,320), at the cost of 44 more merged sessions (1,692 vs 1,648). The share of my sessions that map to exactly one GA4 session is effectively tied (98.72% vs 98.75%).
- Reasoning: dropping data needs a justification, and the merge-rate difference is too small to provide one. The edge for A is modest on one month of data, so treat it as a preference, not a decisive result.
- The `exclude_user_engagement` switch stays in the model so the experiment can be rerun on a wider date range.

### Sessionization validation vs GA4's own sessions

Compared my sessions against GA4's (`user_pseudo_id` + `ga_session_id`), December 2020 dev range. Analyses: `compare_sessionization`, `validate_my_sessions`, `validate_ga4_vs_my_sessions`, `inspect_merged_sessions`, `diagnose_ga4_timeout` (all in `analyses/`).

| Measure | A: `user_engagement` included (chosen) | B: excluded |
|---|---|---|
| My sessions | 131,719 | 131,833 |
| GA4 sessions in the comparison | 133,368 | 133,320 |
| Total-count ratio (my sessions / GA4's 133,368) | 0.9876 | 0.9885 |
| My sessions with exactly one GA4 ID | 130,027 (98.72%) | 130,185 (98.75%) |
| My sessions that merged 2+ GA4 sessions | 1,692 (1.28%) | 1,648 (1.25%) |
| GA4 sessions reproduced intact | 133,309 (99.96%) | 133,145 (99.87%) |
| GA4 sessions I split into 2+ | 59 | 175 |
| GA4 ID changes inside my sessions (gap under 30 min) | 2,125 | 1,985 |
| Gaps over 30 min where GA4 also started a new session | 99.82% (27,355 of 27,404) | 99.39% (27,376 of 27,543) |

Notes on the table:
- No sessions came back with zero GA4 IDs, so null `ga_session_id` is not driving the gap.
- Variant B is measured against 133,320 GA4 sessions, not 133,368. The 48 missing are inferred to be GA4 sessions made up only of `user_engagement` events, which vanish when those events are filtered. (Inferred from the count difference, not directly verified.)
- Total-count ratios alone can hide offsetting errors, so judge by the two clean-match shares.

**Result (Variant A):** about 99.96% of GA4 sessions are reproduced intact, and about 98.7% of my sessions correspond to exactly one GA4 session. Almost all of the disagreement is me merging sessions that GA4 split, not the reverse.

**Is GA4 using a shorter timeout? Probably not.** Share of events where GA4 started a new session, by gap since the user's previous event (Variant A):

| Gap | GA4 split rate |
|---|---|
| under 1 min | 0.03% |
| 1-5 min | 0.6% |
| 5-10 min | 3.4% |
| 10-20 min | 7.7% |
| 20-30 min | 17.9% |
| over 30 min | 99.8% |

The rate climbs gradually and only jumps past 30 minutes. A shorter fixed timeout would show a sharp jump at that cutoff, so keeping the 30-minute window is consistent with the data. (Rates are not comparable across variants, since removing events changes the gaps.)

**Still unexplained:** why GA4 splits about 1.3% of sessions where a 30-minute rule does not, and why the split rate rises with gap length. Not yet tested:
- A change of traffic source/campaign. Caveat: the `traffic_source.*` fields in `stg_events` are, as far as I know, the user's first-touch acquisition source, not the current session's, so they cannot show this. Session-level source/medium, if present, would be in `event_params`. Check the schema before building any traffic-source reporting on those columns.
- Whether the event starting each new GA4 session is `session_start`.
- My range starts Dec 1, so visits that began Nov 30 are cut at the boundary.
- (Dropped: "GA4 splits at midnight". I believe that was Universal Analytics behavior, not GA4's. Test whether boundaries cluster at 00:00 UTC before claiming it.)

## Marts, KPIs and funnel (built 2026-11-22)

**Models:** `sessions` (one row per session), `int_session_funnel` (in-order step timestamps), `funnel_daily` (strict funnel by date and device), `kpi_daily` (loose KPIs by date and device). Analyses for charting: `summary_kpis`, `summary_funnel`.

**Decisions**
- **Strict ordered funnel:** a session counts at a step only if it reached all earlier steps in order, starting from `view_item`. Sessions with no `view_item` are excluded. Events with identical timestamps may satisfy the next step (`>=`), because their true order is unknown.
- **Bounce (project definition, not GA4's):** a session with exactly one `page_view` event. Counts events, so a reload counts as a second view; sessions with zero `page_view` events are not bounces. The GA4-style engaged-session definition was dropped.
- **KPI rates are loose** (a step counts if it happened anywhere in the session); the funnel is strict. Counts are the source of truth; sum counts before dividing when combining days.
- **Stopped investigating the funnel gap** once it was broken into two documented causes. The data is a demo store, so the exact cause of the shipping-order quirk is not worth more time. Possible follow-up: relax ordering inside the checkout block.

**Headline KPIs (Dec 1-31, 2020, Variant A sessions)**

| Metric | Value | Definition |
|---|---|---|
| Sessions | 131,719 | 30-minute inactivity rule |
| Bounce rate | 51.9% (68,402) | Exactly one `page_view` event |
| Add-to-cart rate | 6.4% (8,402) | Sessions with `add_to_cart` |
| Checkout rate | 3.3% (4,341) | Sessions with `begin_checkout` |
| Conversion rate | 1.6% (2,112) | Sessions with `purchase` |

**Strict ordered funnel**

| Step | Sessions | % of previous step | % of all sessions |
|---|---|---|---|
| All sessions | 131,719 | n/a | 100% |
| View item | 27,779 | 21.1% | 21.1% |
| Add to cart | 8,395 | 30.2% | 6.4% |
| Begin checkout | 3,009 | 35.8% | 2.3% |
| Add shipping info | 1,757 | 58.4% | 1.3% |
| Add payment info | 1,367 | 77.8% | 1.0% |
| Purchase | 1,010 | 73.9% | 0.8% |

- Biggest losses are early: only 30% of item viewers add to cart, and 36% of cart sessions begin checkout. Checkout steps retain 58%, 78%, and 74%.
- About 3.6% of item-viewing sessions end in a strict purchase (1,010 of 27,779; own calculation).
- Loose and strict counts nearly agree through add-to-cart (8,402 vs 8,395) and separate at checkout (4,341 loose vs 3,009 strict).

**Why strict purchases (1,010) are fewer than purchase sessions (2,112)**

The strict funnel drops 1,102 purchasing sessions (52%):

| Group | Sessions | Notes |
|---|---|---|
| All five checkout steps present, but no valid order | 579 | 564 break at "shipping info after checkout", 6 at "checkout after cart", 9 not seen in the output. Cause not investigated. |
| Purchase and checkout events, but no `add_to_cart` in the session | 522 | 139 (27%) had an `add_to_cart` in an earlier session (lower bound: data starts Dec 1). Saved-cart theory partly supported; the other 383 are unexplained. |
| Not accounted for | about 1 | My arithmetic: 1,102 - 579 - 522 |

Every purchasing session shown had a `view_item`, so a missing `view_item` is not the cause. The funnel is reliable for step-to-step drop-off but undercounts purchases. Always report 1,010 (strict) next to 2,112 (any purchase event).

**Checked:** zero-page-view sessions are about 3-9% of sessions each day. The 51.9% bounce rate still needs a footnote because of the shift in page-view counts around Dec 28-29 (see the daily trend section).

## Daily trend report (built 2026-11-23)

A day-over-day KPI report that flags unusual days. Two parts:

1. **dbt model `kpi_daily_changes`** (SQL). Rolls `kpi_daily` up to one row per day (sessions, bounce, add-to-cart, checkout, and conversion rates), then adds the change from the previous day and a z-score against the previous 7 days (window functions). A day is flagged when |z| >= `anomaly_z` (default 3.5). The five metrics are generated with a Jinja loop instead of copy-pasted SQL. Tests: unique and not-null `session_date`.
2. **Python script `analysis/daily_trend_report.py`.** Reads the model and `funnel_daily` from BigQuery (application-default credentials, no key files) and writes the outputs below.

| Output | Purpose |
|---|---|
| `reports/flagged_days.md` | Only the unusual days, biggest first (the file to open) |
| `reports/flagged_days.csv`, `reports/daily_kpi_trend.csv` | Flagged pairs, and every day with changes and z-scores |
| `docs/img/daily_trend.png` | Five small charts, flagged days in red |
| `docs/img/funnel.png` | Strict funnel chart |

Run: `dbt build --select kpi_daily_changes`, then `GCP_PROJECT=<project-id> python analysis/daily_trend_report.py` from the repo root.

**Choosing the threshold.** A 7-day baseline gives a noisy standard deviation, so I simulated pure random noise to see how often each cutoff fires:

| Cutoff | Noise days flagged | False flags per month (5 metrics) |
|---|---|---|
| 2.5 | about 6% | about 7 |
| 3.0 | about 3% | about 4 |
| 3.5 | about 1.7% | about 2 |

Default set to 3.5. The simulation assumes independent noise; real traffic has weekly patterns, so expect somewhat more.

**Testing.** Rendered the Jinja locally and read the generated SQL, ran the script's functions on synthetic data, and checked the chart layout before the first run on BigQuery.

**First results (Dec 2020).** Three days were flagged:

| Date | Metrics flagged | Sessions vs previous day | Conversion rate vs previous day |
|---|---|---|---|
| 2020-12-08 | 1 | +39.0% | -18.9% |
| 2020-12-20 | 2 | -8.2% | -49.7% |
| 2020-12-29 | 1 | +2.1% | -37.7% |

From the chart, the flagged metrics are sessions (Dec 8), add-to-cart and checkout rate (Dec 20), and bounce rate (Dec 29, about 46% to about 7%); confirm in `reports/flagged_days.md`. The Dec 29 bounce collapse is not caused by missing `page_view` events: zero-page-view sessions stay at about 3-9% of sessions all month, while single-page-view sessions fall from 1,547 (Dec 28) to 250 (Dec 29) and multi-page-view sessions rise from 1,599 to 2,951 with total sessions flat. Investigated further (2026-11-30): page views per session rise about 40-47% while scroll and engagement per session barely move; same-URL repeats within 2s rise from about 10 to 400-500 a day but explain only about 13% of the extra page views; the rest is spread across nearly all pages. Cause not determinable from the data (tracking change suspected). Bounce is 55.6% for Dec 1-27 and 17.0% for Dec 28-31. The method flags sudden moves, not gradual drift, so the steady decline in rates through the month is not flagged.

## Ingestion tool (Go): plan change (2026-11-24)

Creating a Cloud Storage bucket requires billing to be enabled, so the original design (replay to a bucket, then load) is split in two:

1. **Stage 1, no billing needed:** `pipeline replay` copies each day's `events_YYYYMMDD` table from the public dataset into the project's `raw` dataset with `CREATE OR REPLACE TABLE ... AS SELECT *`. Rerunning a day replaces it, so it is idempotent. A date range runs days concurrently with retries; one failed day does not stop the others. A backfill is just `replay --from --to`.
2. **Stage 2, after enabling billing:** add a Cloud Storage landing zone (`replay` writes files, a new `load` command reads them), then `check` for freshness, row-count, and schema checks.

Code is in `ingest/` (`cmd/pipeline`, `internal/dates`, `internal/replay`, `internal/bq`). Only `internal/bq` imports the BigQuery client, so the rest is unit-tested with a fake runner. **First run (2026-11-24):** `replay --from 2020-12-01 --to 2020-12-31` copied all 31 days into `raw` (31 ok, 0 failed, first attempt every time, about 1.45 GB scanned, 2.3 to 6.6 seconds per day). Known simplification: permanent errors are retried like transient ones.

**`check` (drafted 2026-11-24):** for each day, compares `raw.events_YYYYMMDD` with its source table (exists, non-empty, same row count, same schema including nested fields) using table metadata only, and exits non-zero if any day fails so a scheduler can alert on it. Unit-tested with a fake inspector. First run (2026-11-24): 31 ok, 0 failed. **Break-and-repair demo:** deleted `raw.events_20201216`; `check` reported it missing (30 ok, 1 failed); `replay --from 2020-12-16` restored it in 4.8 seconds (67,497 rows); `check` then passed 31 of 31. The output is in the README.

After a replay, point the dbt source at the raw dataset (`database` and `schema` in `_ga4__sources.yml`); nothing else in dbt changes.

## 5. Setup progress

**Google Cloud project ID:** `bigquery-analysis-515217` (dbt dataset: `analytics_dev`, location: US)

- [x] Google Cloud project created, BigQuery console working
- [x] Ran exploratory queries 1-4 against the public GA4 dataset
- [x] Create `analytics_dev` dataset (location: US)
- [x] Create project folder + Python virtual environment
- [x] `pip install dbt-bigquery`
- [x] Install gcloud CLI; run `gcloud auth application-default login`
- [x] `dbt init` (BigQuery, oauth method) and `dbt debug` passes
- [x] `git init`, add `.gitignore` (include `target/`, `logs/`, `.venv/`, any credentials), first commit
- [x] Declare public dataset as a dbt source
- [x] Write `stg_events` (flatten needed `event_params`, convert timestamp)
- [x] Add basic tests (not-null `user_pseudo_id` and `event_timestamp`, accepted event names)
- [x] Sessionization model (30-minute inactivity, window functions)
- [x] Validate sessions against `ga_session_id` (session-level check done for both variants; Variant A chosen)
- [x] `sessions` mart + tests
- [x] Strict funnel (`int_session_funnel`, `funnel_daily`) + tests
- [x] `kpi_daily` + summary queries
- [x] First README drafted (needs screenshots)
- [x] Daily trend report run (`kpi_daily_changes`, `daily_trend_report.py`)
- [x] Zero-page-view check (zero-page-view sessions are about 3-9% every day, so they do not explain the Dec 29 bounce collapse)
- [ ] Screenshots: funnel chart, `dbt docs` lineage graph
- [x] `customers` and `int_purchases` built and run (revenue included)
- [x] retention cohorts (`int_new_visitors`, `retention_cohorts`) built and run
- [x] Go `replay` written and run: Dec 2020 copied into `raw`, 31 of 31 days ok
- [ ] Point the dbt source at `raw`, rebuild, and confirm the totals are unchanged (131,719 sessions, 2,112 purchase sessions, 1,010 strict purchases)
- [x] Go `check` command run on Dec 2020: 31 ok, 0 failed (table exists, non-empty, same row count and schema as the source; metadata only)
- [x] README updated for the Go tool and the daily trend report
- [x] `check` demo: deleted `raw.events_20201216`, check failed (30 ok, 1 failed), `replay` restored it, check passed (31 ok); added to README
- [x] Go `freshness` command run: with `--expect-through 2021-01-05` it reported `STALE` (latest day 2020-12-31, 5 days behind) and exited non-zero; added to README. Gap-detection path not yet run against a real dataset
- [ ] Go `load` and a Cloud Storage landing zone (needs billing for a bucket)
- [ ] Orchestration, incremental models, CI/CD

## 6. Edge cases to handle and document

- Sessions that span midnight / batch boundaries
- Duplicate events
- Late-arriving data and backfills
- Bot or abnormal traffic
- Placeholder values in the obfuscated data
- Identity stitching (anonymous to logged-in), if the data supports it

## 7. Problems and fixes

*Add entries as they come up: what broke, what I tried, what fixed it.*

| Date | Problem | Cause | Fix |
|---|---|---|---|
| 2026-11-19 | `dbt run` failed with "default credentials were not found" | `gcloud auth application-default login` had not been run | Ran it and accepted the consent screen |
| 2026-11-19 | Traceback ending in `MessageToJson() got an unexpected keyword argument 'including_default_value_fields'` | protobuf 5.x installed; dbt 1.8 expects 4.x. It also masked the real credentials error | `pip install "protobuf<5"` |
| 2026-11-19 | pip reported dbt-core needs `agate<1.10` but 1.14.2 was installed | Version conflict in the environment (Python 3.8 is old) | `pip install "agate<1.10"`; pinned versions in `requirements.txt` |
| 2026-11-20 | `dbt test` failed to compile: `{{ ref 'stg_events'}}` | `ref` is a function and needs parentheses | `{{ ref('stg_events') }}` |
| 2026-11-20 | Parsing error: "test arguments must be a dict, got NoneType" | Stray colon after a test name / indentation in the model YAML; also `tests:` renamed to `data_tests:` in dbt 1.8 | Fixed the YAML and used `data_tests:` |
| | | | |

## 8. Things to remember

- Commit notes together with the code they describe.
- Date every entry.
- Write the polished README last.

## 9. Open questions

- Why do single-page-view sessions collapse from Dec 28-29 (a tracking change, such as repeated `page_view` events?), and does the 51.9% headline need a footnote?
- Should anomaly detection also catch gradual drift (longer or same-weekday baseline)?
- What explains GA4 splitting ~1.3% of sessions that a 30-minute rule keeps together? (traffic-source change? check session-level source params)
- Does the Variant A vs B result hold on the full Nov-Jan range?
- Which orchestrator: Dagster or Airflow?
- Parquet or NDJSON for files written to the bucket?
- How far to go: stop after batch + CI/CD, or add Terraform / streaming as stretch goals?


## Customers and revenue (built 2026-11-30)

`int_purchases` collapses purchase events to orders by `transaction_id` (earliest event wins; events without one are each their own order). `customers` adds orders and revenue per visitor. Results: 104,315 visitors, 15.3% repeat, 1,975 purchasers (1.9%), 2,404 orders from 2,434 purchase events (28 orders with duplicate events), revenue $158,726, AOV $68.71 over the 2,310 orders with revenue.

Findings: 94 orders have no `transaction_id` and 94 have zero revenue (probably the same incomplete events; `check_zero_revenue_orders` now reports `no_txn_and_zero_revenue` to confirm). Orders (2,404) exceed purchase sessions (2,112) because 295 orders share a session with another order. 3 purchase sessions have no credited order, probably because their `transaction_id` was already credited to another visitor (unconfirmed). `orders_without_revenue` originally counted only null revenue and read 0; it now counts zero or null.

## Retention cohorts

- New visitor = first session in the range contains `first_visit`: 96,768 of 104,315 visitors (92.8%). 4 visitors have `first_visit` outside their first session (ignored).
- Retention = active on exactly day N; unobservable cells are dropped. Pooled: D1 4.0%, D3 1.0%, D7 0.6%, D14 0.3%, D21 0.1%, D28 0.06% (D28 is 3 cohorts, 6 visitors).
- Caveats: visitors are devices, UTC dates, one month of data.
