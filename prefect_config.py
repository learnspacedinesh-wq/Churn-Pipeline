"""
Where is Prefect? Shared by run_pipeline.py, main.py and scripts/smoke_test.py.

Order: environment variables -> active Prefect profile (set by `prefect cloud login`
or `prefect config set PREFECT_API_URL=...`). If neither is set, Prefect would
silently start a temporary in-process server that nobody else can see, so we
treat that as "not configured".
"""

import os

from prefect.settings import get_current_settings


def prefect_api():
    """Return (api_url, api_key); api_url is None when Prefect is not configured."""
    settings = get_current_settings()
    url = os.getenv("PREFECT_API_URL") or settings.api.url
    key = os.getenv("PREFECT_API_KEY") or (settings.api.key.get_secret_value() if settings.api.key else "")
    return (url.rstrip("/") if url else None), key


HOW_TO_FIX = """
Prefect is not configured, so runs and logs would go to a temporary server that
the API / dashboard cannot see. Do ONE of these, then start again:

  Prefect Cloud (recommended):
      prefect cloud login

  Local Prefect server:
      (terminal 1)  prefect server start
      (once)        prefect config set PREFECT_API_URL=http://127.0.0.1:4200/api
"""
