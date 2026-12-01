# Real-time ETF market surveillance on Databricks: reference implementation

Sample code for ETF market surveillance: every price on every venue is scored within seconds of arrival, alerts are
explained, and alerts are corrected automatically when the reference data (iNAV, NAV, corporate actions) behind them
is restated, arrives late, or a stretch of prices was never evaluated. Original alerts are never changed; corrections
are published as labeled replay events.

> **Sample code, provided as-is.** It shows one way to build this on Databricks and is not a supported product. It
> ships with a synthetic market feed so it can run end to end; review, test and adapt it before using it with real data.

## What it does

```
            Kafka (Event Hubs)                         Lakebase (Postgres)                     Kafka
 prices ──┐                                     ┌─ facts versions, feature state, ─┐
 facts  ──┼─► etf_hot (SDP, 1 s trigger) ───────┤  alert state, outbox, rules      ├──► etf-alerts
          │     ForEachBatch: features ►        └─ telemetry ──► Lakebase CDF ─────┘      (raised / updated /
          │     Model Serving score ► rules ►                        │                     retracted)
          │     publish ► SHAP explain                               ▼                        ▲
          │                                                    Delta telemetry                │
          └─► Bronze ─► etf_history (SDP, 1 min) ─► Silver prices, bitemporal Silver facts,   │
                         DLQs, completeness, alert history                                    │
                              │                                                               │
                              ├─► etf_reconcile (job, every 60 s): restatements, late facts, ─┘
                              │     hot-path gaps re-run with the hot path's own code (reads Silver)
                              ├─► publish_context (job, every 5 min) ─► Lakebase context features
                              └─► etf_gold (SDP, scheduled, rolling window): prices × facts as known / corrected
                                    (Iceberg-readable, for analytics and audit)
                         Unity Catalog governance: entitlements as rows, row filters, governed views
```

- **Hot path (`etf_hot`)**: two validated Kafka views feed one ForEachBatch sink. Per micro-batch it applies the facts
  as known at each price's arrival, computes features, scores on one Model Serving endpoint, applies rules and
  suppression, writes alert state and an outbox in one Lakebase transaction, publishes to Kafka, then adds SHAP reason
  codes. Target: alert published under 10 s after the price arrives.
- **Durable path (`etf_history`)**: Bronze to validated Silver, a bitemporal facts table (business time and system
  time), dead-letter queues with reason codes, completeness checks against producer control totals, and the alert
  history.
- **Corrections (`etf_reconcile`)**: for windows whose data is complete, re-runs the hot path's code on the facts as
  known and as corrected, reading Silver directly, and publishes the differences as labeled replay events through the
  same outbox. Idempotent: a rerun publishes nothing new.
- **Gold (`etf_gold`)**: every price joined to the facts as known and as currently believed. REPLACE WHERE tables
  refreshed on a schedule, recomputing only a rolling window of recent prices; readable from Iceberg engines.
- **Governance**: personas and entitlements as data, policy functions, governed views; base tables are not granted.

## Quick start

See [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) for the full steps. In short:

```bash
OWNER=<you> RG=<rg> NS=<namespace> LOC=<region> src/synthetic/create_infra.sh      # Event Hubs (or use your Kafka)
# secret scope + Lakebase project + DDL + Lakebase CDF + catalog: see docs/DEPLOYMENT.md
databricks bundle deploy --profile <p> --var warehouse_id=<id> --var eh_bootstrap=<namespace>.servicebus.windows.net:9093
databricks bundle run etf_history_load --profile <p> ...     # synthetic 12-month facts history (optional)
databricks bundle run etf_train --profile <p> ...            # train + register the model (synthetic data)
databricks bundle run etf_endpoint --profile <p> ...         # Model Serving endpoint
databricks bundle run etf_session --profile <p> ...          # one benchmark session on the synthetic feed
databricks bundle run etf_governance --profile <p> ...       # Unity Catalog governance
```

## Documentation

| Doc | What's in it |
|---|---|
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | How each component works and why |
| [docs/DATA_MODEL.md](docs/DATA_MODEL.md) | Kafka messages, Delta tables, Lakebase tables, alert and replay events |
| [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) | Infrastructure and first deployment, step by step |
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | Running it day to day: start/stop, schedules, monitoring, cost, teardown |
| [docs/CUSTOMIZATION.md](docs/CUSTOMIZATION.md) | Plugging in real feeds, rules, models and personas |
| [docs/DESIGN_NOTES.md](docs/DESIGN_NOTES.md) | Key design choices and the alternatives considered |
| [docs/BENCHMARK.md](docs/BENCHMARK.md) | The synthetic benchmark and measured results |

## Repository layout

```
databricks.yml              bundle variables (every environment-specific name) and the dev target
resources/                  pipelines (etf_hot, etf_history, etf_gold), jobs, the landing volume
src/framework/              core logic shared by the pipelines and jobs: validation, as-of facts, features, decisions,
                            scoring client, model (pyfunc), hot-path sink, publisher, Lakebase client, enrichment,
                            context features, reconcile core
src/pipelines/              etf_hot.py, etf_history.py, etf_gold.py (Lakeflow Spark Declarative Pipelines)
src/jobs/                   reconcile, publish_context, gold_refresh, train_model, deploy_endpoint,
                            corrections_impact, pipeline_control
src/setup/lakebase_ddl.sql  Lakebase schemas and tables (state, outbox, rules, telemetry)
src/governance/             Unity Catalog governance SQL
src/synthetic/              synthetic market and benchmark harness (simulator, producer, history generator,
                            fault injection, session helpers, Event Hubs script, harness DDL)
tools/                      benchmark reports, trace notebook, governance check, dashboard builder
tests/                      unit tests (stale-quote rule, enrichment, context features)
```
