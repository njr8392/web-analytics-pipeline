# Days with unusual KPI movement

A day is listed when a metric is far from its previous-7-day baseline (|z| >= 3.5 by default; set with the anomaly_z dbt variable).
This is a screening heuristic: check each flag against the calendar (holidays, outages)
before treating it as a problem.

| Date | Metric | Value | Previous day | Change | z-score |
|---|---|---|---|---|---|
| 2020-12-29 | Bounce rate | 7.37% | 46.55% | -84.2% | -5.76 |
| 2020-12-20 | Checkout rate | 1.57% | 2.54% | -38.3% | -4.13 |
| 2020-12-08 | Sessions | 7,468 | 5,371 | +39.0% | +3.67 |
| 2020-12-20 | Add-to-cart rate | 3.87% | 5.19% | -25.4% | -3.59 |
