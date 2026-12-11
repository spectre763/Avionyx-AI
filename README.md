# Avionyx AI
**Beyond flights. Into intelligence.** Aviation data engineering and operational intelligence for historical flight records.

## Quick start (Mac / Windows / Linux)
1. Download [US DOT 2015 Flight Delays and Cancellations](https://www.kaggle.com/datasets/usdot/flight-delays), extract the archive and keep only `flights.csv` (about 5.82 million records; other CSVs not needed). You may need a Kaggle account.
2. Extract this project, open its root in Terminal and run `python3 -m http.server 8000 --directory public` (on Windows use `py -m http.server 8000 --directory public`).
3. Visit http://localhost:8000. The workspace is initially empty. Select the file, choose scope and click Analyze dataset. Quick mode reads the first 250,000 rows, extended mode first one million, full mode scans the complete file. The file is never posted to the server. Allow time and memory for full analysis; use a smaller scope if your browser struggles. Limit: 1 GB. No dependencies or key for local analytics.
4. Explore the sidebar and export results. Clear workspace discards state. Refreshing also clears state. No localStorage or database stores your uploaded dataset.

For a small manual smoke test, select `tests/fixtures/flights.csv` (synthetic eight-row fixture, not a public demo or real airline data). Expected: 8 scanned, 7 accepted, 1 rejected, 4 eligible arrivals, 25% on time, 1 matched cause record, 1 mismatch and 1 incomplete. Test fixtures are not in `public`.

## GitHub and Vercel
Do not commit Kaggle data, credentials or generated Spark tables. Gitignore excludes CSVs except the tiny test fixture. In a fresh GitHub repo named `Avionyx-AI`, do not initialize a README. From this directory:
```bash
git init
git add .
git commit -m "Build Avionyx AI"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/Avionyx-AI.git
git push -u origin main
```
Import the repo at https://vercel.com/new. Root `./`, framework Other, install `npm install --ignore-scripts`, build `npm run build`, output `public`, Node 22. `vercel.json` specifies these settings. Deploy. A static frontend and optional serverless AI endpoint are included. Vercel handles no CSV upload because analysis runs in a Web Worker on the user's device. This design deliberately avoids large serverless request bodies and separate hosting costs. Vercel deployment has not been performed in the development environment. Test on your Mac and deployed URL.

### Optional Gemini tool routing
The default assistant works offline through deterministic intent matching and read-only analytical functions. To enable actual LLM tool selection, create a Gemini API key at https://aistudio.google.com/apikey. Set the following Vercel environment variables and redeploy:
- `GEMINI_API_KEY` (server only, never commit)
- `AI_ACCESS_CODE` (long random secret shared only with authorized demo users)
- `GEMINI_MODEL` (optional, defaults to `gemini-2.5-flash`; choose an available model for your account)

Open AI assistant, expand Optional Gemini tool selection, check the box and provide the access code. Only the question is sent to Gemini through `/api/assistant`; no raw rows or computed metrics are sent. Model selects one allowlisted tool; the browser renders actual local metrics deterministically. No free-form model assertions or arbitrary SQL. If endpoint fails, local routing remains available and is labelled. Live Gemini execution requires credentials and has not been verified. API billing/quota applies. Shared access code is a demo safeguard, not production authentication or rate limiting. Keep endpoint disabled if making an unrestricted public deployment; for production, add identity, per-user quotas and abuse controls. Do not put sensitive data into questions. The local Python HTTP server only serves static assets and does not run the AI endpoint.

## Architecture
```
flights.csv -> streaming Web Worker -> schema check / typed data -> aggregate facts
            -> airline / route / month / hour tables -> dashboard + local tools -> CSV/JSON
                           optional question only -> Vercel API -> Gemini tool name

Same source, separate compute path:
Unity Catalog Volume -> Spark Bronze Delta -> Silver valid + rejected Delta
   -> Gold fact + dimensions + analytics / reconciliation / audit / model tables
```
The browser implements a Medallion-inspired in-memory pipeline, **not Spark**. PySpark and SQL are provided as a separate runnable implementation; the website does not currently query Databricks or launch Spark jobs. This is a conscious portfolio deployment tradeoff, rather than claiming a static website runs distributed Spark. To integrate them in production, use authenticated object storage uploads, a Databricks Job, persistent Gold data and an API to retrieve per-user results.

## Run actual PySpark in Databricks
1. Open [Databricks Free Edition](https://www.databricks.com/learn/free-edition). Select a writable catalog, e.g. `workspace` or `main` (actual name varies). Create a dedicated schema `avionyx` and volume `input` via Catalog Explorer; upload `flights.csv` into the volume. Use a small fixture first to verify setup. Free Edition quotas may limit full-file runs.
2. Import `databricks/01_medallion.py` as a Python source notebook (the file begins with Databricks notebook source marker). Attach available compute. Set widgets `csv_path` (e.g. `/Volumes/workspace/avionyx/input/flights.csv`) and `schema` (e.g. `workspace.avionyx`). If widgets initially aren't displayed, run the widget cell first, or edit default values. Run all. This overwrites Avionyx tables in the selected schema, so choose a dedicated schema. It does not overwrite source files.
3. Inspect Bronze, Silver, rejected and Gold Delta tables in Catalog Explorer. Run `02_analytics.sql` in a SQL notebook or editor, with matching catalog/schema selected. Use the output as interview evidence.
4. Optional local Spark: create a Python 3.11 virtual environment, install Java compatible with your chosen Spark version (Java 17 recommended for Spark 3.5/4), `pip install -r engine/requirements.txt`, then `python engine/run_spark.py /path/to/flights.csv`. The local runner persists Parquet tables using a local Hive metastore rather than Delta. Run in a writable project directory; if rerunning use the same metastore. The Spark code is syntax-checked but not runtime-tested here because PySpark is absent. No Databricks workspace or credentials available.

## Data contract and methodology
Required columns (the original CSV has more): YEAR, MONTH, DAY, AIRLINE, FLIGHT_NUMBER, ORIGIN_AIRPORT, DESTINATION_AIRPORT, SCHEDULED_DEPARTURE, DEPARTURE_DELAY, ARRIVAL_DELAY, CANCELLED, DIVERTED, AIR_SYSTEM_DELAY, SECURITY_DELAY, AIRLINE_DELAY, LATE_AIRCRAFT_DELAY, WEATHER_DELAY. Airport/carrier codes remain literal, including numeric airport identifiers; no external lookup file required. Date validates Gregorian calendar, time validates HHMM including 2400; 2400 is bucketed as 00 on the source date without claiming actual timestamp conversion. Required fields validate, optional delay fields may be missing. Cancelled and diverted are mutually exclusive under this project's rules. A CSV structure with invalid quoting fails clearly, rather than silently shifting columns. Blank physical lines are skipped. Spark CSV reader and JS reader have different parsing implementation; exact parity for malformed records is not established.

- Grain: accepted source flight records, not verified distinct flights. Repeated projected records are review signals and remain in metrics. Browser duplicate audit checks first 250k accepted records; Spark checks projected repeats across accepted rows. An actual duplicate may require flight identity and source evidence.
- On-time: signed arrival delay <15 minutes among non-cancelled, non-diverted records with observed arrival delay. Mean delay includes negative/early values. Cancellation rate denominator = all accepted records. Missing eligible arrival/departure delay is flagged, not filled with zero.
- Reconciliation: for observed non-cancelled/non-diverted flights arriving >=15 minutes late with all 5 nonnegative reported causes, compare sum of causes to arrival delay with 1-minute tolerance. Missing causes are excluded; mismatch is review, not proof of a reporting error. Cause totals only use comparable records. Long-delay review threshold 180 minutes; top 100 examples, not safety predictions.
- Source accounting: scanned = accepted + rejected. Quality issue counts overlap, so do not sum them. Only first 300 issue examples retained. Browser group maps capped at 30k distinct keys each, overflow aggregated; route table top 100 matching by volume; full CSV can be scanned but isn't held as raw rows. Quick/extended scopes are prefixes, not random samples. Export JSON includes computed aggregates, not raw rows.
- Historical delay baseline: 2015 Jan–Sep training, Oct–Dec chronological holdout. Estimate probability by carrier+route frequency when >=30 train records; fallback carrier with >=30, then global training rate. Compare Brier scores (lower better); accuracy threshold 0.5. Only noncancelled/nondiverted flights with known arrival delay. No time leakage from holdout. Not real-time or a trained ML classifier; no current flight forecasts. Prefix sampling may lack holdout. Group caps in browser may make its results approximate for very high cardinality.
- SQL demonstrates CTEs, joins, window functions and star-style fact/dimension tables. Spark tables use columnar storage; no claim of performance benchmark vs Pandas.

## Verification
`npm run build` (syntax checks), `npm test` (Node tests). `python -m py_compile databricks/01_medallion.py engine/run_spark.py`. `tests/browser_smoke.py` is an optional Chromium UI test harness (install Playwright, set CHROMIUM to the executable). It inlines the real source and runs the actual processing engine through a worker adapter because localhost and native workers were blocked in the environment. This verifies UI logic, not hosted worker execution. Use the fixture on a normal browser over HTTP to validate the real worker path. The original Kaggle CSV is not bundled or tested; browser full-size performance, live API, Databricks and Vercel remain unverified.

## Source layout
`public/`: UI, streaming engine, worker, local assistant. `api/`: optional Gemini router. `databricks/`: Python notebook and SQL. `engine/`: local Spark runner. `tests/`: Node tests, tiny synthetic fixture, UI harness. `.github/workflows/ci.yml`: syntax and core tests on GitHub pushes/PRs (not deployment gate). `INTERVIEW.md`: interview guide.
