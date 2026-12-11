# Avionyx AI — EY interview preparation

## 60-second introduction
Avionyx AI is an aviation operations intelligence platform that transforms a single historical flight CSV into reliable analytics. It validates records, identifies missing measurements, separates cancellations and diversions from completed flights, and reconciles reported delay-cause minutes with arrival delays. The user uploads one CSV through a clean homepage and receives an interactive dashboard with carrier, route, delay, data-quality and audit reports. The browser processes files locally to avoid large server uploads. A separate PySpark/Databricks implementation persists Bronze, Silver and Gold Delta tables and uses Spark SQL CTEs, joins and window functions. The assistant retrieves trusted metrics; an optional Gemini endpoint selects a read-only tool. A chronological historical risk baseline compares Brier score with a global baseline. I distinguish the working browser application from the separately executed Spark pipeline.

## Pipeline stages
Bronze preserves original CSV records plus source/timestamp metadata in Databricks. Silver validates dates, codes, flags and delay values, separating rejected rows. Gold computes a flight fact table, carrier/date dimensions and business aggregates. The audit verifies received = accepted + rejected. The web app implements equivalent conceptual stages in memory, not persistent Delta tables. Run the notebook before claiming hands-on Databricks execution.

| Interview question | Answer |
|---|---|
| Why PySpark? | The source has ~5.82M records. Spark can process partitioned data and distribute aggregations. Small data may be faster locally. |
| Why not Pandas? | Pandas primarily uses one machine; Spark can distribute work and spill to disk. |
| Transformation vs action? | filter/select/join construct a plan; count/show/write trigger execution. |
| What is a shuffle? | Redistributing records between partitions, e.g. by route for groupBy. |
| What is a broadcast join? | Send a sufficiently small dimension to executors to reduce shuffling large facts. |
| Why preserve Bronze? | Traceability, reprocessing and auditability. |
| Why Delta? | ACID, transaction log, schema enforcement and time travel. |
| CTE vs window? | CTE names an intermediate query; window operates across rows while preserving row grain. |
| Why not count cancelled flights as delayed arrivals? | No observed comparable arrival; separate cancellation KPI. |
| Why not fill missing cause values with zero? | Missing is unknown, not an observed zero. |
| What is reconciliation? | Compare reported cause sum vs arrival delay for comparable delayed flights; record-count balance separately. |
| What is a duplicate? | Repeated projected rows are flagged; exact business identity is not assumed. |
| Why chronological holdout? | Avoid training on later records when evaluating future-like historical risk. |
| What is Brier score? | Mean squared error of probability versus binary outcome. Lower is better. |
| How do you prevent hallucination? | Model only returns an allowlisted tool; output is computed from actual local aggregates. |
| Does Vercel run Spark? | No; it hosts browser UI and optional small AI endpoint. Spark pipeline runs separately in Databricks/local Spark. |
| How would you scale production? | Direct object storage uploads, per-user job IDs, Databricks compute, access-controlled Gold tables, API retrieval and observability. |

## Demo sequence
1. Open empty homepage. Select the real Kaggle file or clearly labelled fixture.
2. Show pipeline progress and source row count. Explain prefix vs full-file scope.
3. Explain on-time denominator, carrier table, route search and delay-cause reconciliation.
4. Show quality and audit, download CSV, ask a question using assistant.
5. Show the Databricks notebook and real outputs after executing it yourself. Explain CTEs, joins, window functions and Delta Lake.
6. Discuss limitations and planned integration honestly. Do not claim the original dataset, Spark or live AI was tested unless you ran it.
