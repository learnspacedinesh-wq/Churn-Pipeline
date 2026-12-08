# Telco Customer Churn – Cloud based DataOps pipeline

AIMLCZG549 API-driven Cloud Native Solutions – Assignment 1

We built a small cloud-native data science application around **customer churn** in a telecom company.
A Prefect flow does ingestion, pre-processing and EDA every **2 minutes**, all runs/logs are visible on the
**Prefect Cloud dashboard**, a **FastAPI** service exposes the results and the application details taken
from Prefect's built-in REST API, and a **Streamlit** dashboard shows everything in one place.

```
                +-------------------------  Prefect Cloud (dashboard, schedule, logs, artifacts) ----+
                |                                    ^  REST API (flows, deployments, runs, logs)     |
                +------------------------------------|-----------------------------------------------+
                         ^ runs + logs               |
   data/telco_churn.csv  |                           |
          |        +-----------------+         +-----------+          +---------------------+
          +------> | run_pipeline.py | ------> |  output/  | <------- |  FastAPI  (main.py) | <--- Postman / Swagger
                   |  (flow, 120 s)  |  json,  +-----------+          +---------------------+
                   +-----------------+  png, csv                                ^
                                                                               |
                                                                     Streamlit (dashboard.py)
```

## 1. Business problem (1.1)

Telecom companies lose a lot of recurring revenue when customers leave (churn), and getting a new customer
costs much more than keeping an existing one. The question we look at is: **which customer, service and
billing attributes are linked with churn**, so that the retention team knows which customers to target first.

## 2. Dataset (1.2)

* **Telco Customer Churn** (IBM sample data) – Kaggle: <https://www.kaggle.com/datasets/blastchar/telco-customer-churn>
* 7,043 customers × 21 columns, target column `Churn` (Yes/No, ~26.5 % Yes)
* Stored in `data/telco_churn.csv`. If the file is missing, the ingest task downloads it from the IBM GitHub
  mirror automatically.

## 3. Pipeline steps (1.3, 1.4, 1.5)

`pipeline.py` – every step is a Prefect **task**, all chained in the flow `telecom-customer-churn-analysis`:

| # | Task | What it does |
|---|------|--------------|
| 1 | `ingest-data` | reads the csv (download fallback), validates columns, 2 retries |
| 2 | `profile-data` | **summary statistics**, **data types**, **missing values** (NaN + blank strings), duplicates |
| 3 | `clean-and-impute` | `TotalCharges` text → numeric, **median imputation** for numeric, mode for categorical |
| 4 | `normalize-data` | **Min-Max** (0–1) and **Z-score** normalization, before/after table |
| 5 | `bin-features` | **binning**: tenure groups (0-12/13-24/25-48/49-72 months), MonthlyCharges quartile bands |
| 6 | `encode-features` | **label encoding** for binary columns, **one-hot encoding** for multi-class columns |
| 7 | `correlation-analysis` | Pearson & Spearman (numeric), point-biserial (numeric vs churn), **Cramér's V** (categorical) |
| 8 | `feature-importance` | Random Forest importance + mutual information, baseline model metrics |
| 9 | `visualize-data` | 10 univariate / bivariate charts → `output/*.png` |
| 10 | `publish-results` | `latest.json`, `run_history.json`, Prefect **artifacts** (markdown + tables) |

`run_pipeline.py` serves the flow as deployment `telecom-churn-every-2-minutes` with `interval=120`.
Logs go to Prefect (visible in the cloud dashboard) and to `logs/pipeline.log`.

## 4. How to run

### 4.1 Setup (once)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 4.2 Connect to Prefect Cloud (cloud dashboard)

1. Create a free account at <https://app.prefect.cloud> and a workspace.
2. Login once from the terminal (opens the browser):
   ```powershell
   prefect cloud login
   prefect config view        # should now show PREFECT_API_URL = https://api.prefect.cloud/...
   ```
   The login is saved in the Prefect profile, so the worker, the API and the test script all pick it up
   automatically - no environment variables needed.

(Without Prefect Cloud you can use a local server instead: run `prefect server start` in its own terminal
and once `prefect config set PREFECT_API_URL=http://127.0.0.1:4200/api`.)

If Prefect is not configured, `run_pipeline.py` stops with a message explaining what to do.

### 4.3 Start the services (3 terminals, venv activated, after 4.2)

```powershell
python run_pipeline.py                                   # T1 - scheduled flow every 2 min
uvicorn main:app --host 127.0.0.1 --port 8000            # T2 - API, Swagger at /docs
streamlit run dashboard.py                               # T3 - dashboard at :8501
```

Or with Docker: `docker compose up --build -d` (local Prefect server) – for Prefect Cloud copy `.env.example`
to `.env`, fill it, and run `docker compose up --build -d pipeline-worker api dashboard`.

## 5. API (sub-objective 2)

Swagger UI: <http://127.0.0.1:8000/docs>

| Method | Endpoint | Status | Description |
|---|---|---|---|
| GET | `/api/v1/health` | 200 | service is up |
| GET | `/api/v1/prefect/details` | 200 | flow, deployment, schedule, status, latest run, next run, run statistics |
| GET | `/api/v1/prefect/flows` | 200 | flows registered in Prefect |
| GET | `/api/v1/prefect/deployments` | 200 | deployments with schedule |
| GET | `/api/v1/prefect/flow-runs?limit=` | 200 / 422 | recent runs with state and duration |
| GET | `/api/v1/prefect/flow-runs/{id}` | 200 / 404 / 422 | one run + its 10 task runs |
| GET | `/api/v1/prefect/logs?limit=&flow_run_id=` | 200 | activity logs of a run |
| GET | `/api/v1/results` , `/api/v1/results/{section}` | 200 / 404 | pipeline output |
| GET | `/api/v1/history` | 200 | metrics of last runs (monitoring) |
| POST | `/api/v1/pipeline/run` | 202 / 503 | start an extra run now |

Prefect built-in endpoints used behind these: `GET /admin/version`, `POST /flows/filter`,
`POST /deployments/filter`, `POST /flow_runs/filter`, `POST /flow_runs/count`, `GET /flow_runs/{id}`,
`POST /task_runs/filter`, `POST /logs/filter`, `POST /deployments/{id}/create_flow_run`.

### Testing

* **Postman**: import `postman/churn-api.postman_collection.json` (3 folders: our API, negative tests,
  Prefect API direct). Set `prefectApiUrl`/`prefectApiKey` collection variables for Cloud and use
  *Run collection* – every request has status code tests.
* **Script**: `python scripts/smoke_test.py` – runs 16 checks and saves `evidence/api_test_results.json`.
* **Unit tests**: `python -m unittest discover -s tests -v`

## 6. Report

Copy `report_config.example.json` to `report_config.json`, fill in the group details, then `python generate_report.py` builds `<GROUPID>.docx` from the latest results and the
screenshots in `evidence/`.

## 7. Project structure

```
pipeline.py          Prefect flow + 10 tasks (1.3, 1.4)
run_pipeline.py      2-minute deployment (1.5)
main.py              FastAPI service + Prefect REST API calls (2)
dashboard.py         Streamlit dashboard
scripts/smoke_test.py, postman/, api-tests.http   API testing (3.3)
tests/               unit tests
generate_report.py   builds the Word report
data/ output/ logs/ evidence/
```
