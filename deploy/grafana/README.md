# Grafana Dashboard Bundle

This directory contains a ready-to-import Grafana dashboard for runtime and release health verification of `hdhriptv` using both Prometheus and Loki.

## Files

- `hdhriptv-release-health-dashboard.json`
  - Dashboard title: `HDHR IPTV - Release Health`
  - Dashboard UID: `hdhriptv-release-health`

## Prerequisites

- A Prometheus datasource in Grafana that can query `up{job="hdhriptv"}`.
- A Loki datasource in Grafana that can query `{nomad_job="hdhriptv"}`.

## Import

1. In Grafana, go to **Dashboards -> New -> Import**.
2. Upload `hdhriptv-release-health-dashboard.json`.
3. Map datasource variables during import:
   - `PROM_DS` -> your Prometheus datasource
   - `LOKI_DS` -> your Loki datasource
4. Save the dashboard.

The new recovery panels require application metrics from the soft-gap/probation
release (`stream_soft_gaps_total`, `stream_hard_recoveries_total`,
`stream_source_probation_total`, `stream_startup_admission_*`,
`stream_profile_probe_total`, and `stream_subscriber_disconnects_total`). During
a mixed-version rollout, those panels may show no data for old allocations.

## Notes

- Default time range is `now-6h` and auto-refresh is `30s`.
- The dashboard includes filters for:
  - `instance` (Prometheus target instance)
  - `host` (Loki host label; defaults to `All`)
- The top stat row is intended for release verification windows (fresh deploy check).
- The early hard-recovery stat is the percentage of successful initial
  admissions whose first hard recovery occurs within 60 seconds of the initial
  source selection. Later cycles in the same tune do not inflate the numerator.
  Use a warning threshold above 5% over 30 minutes only after at least 10
  initial admissions; small samples are intentionally not treated as conclusive.
- Soft-gap, probation, admission, profile-probe, and disconnect panels use only
  bounded labels. Correlate individual channels/sources through Loki
  `session_id` and `source_selection_generation`, not Prometheus labels.
