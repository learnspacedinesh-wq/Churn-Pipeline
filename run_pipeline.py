"""
Deploy the churn flow on a 2 minute schedule (DataOps step 1.5).

    python run_pipeline.py          -> register deployment + keep serving it every 120 s
    python run_pipeline.py --once   -> run the flow one time and exit

Where the runs and logs show up depends on the active Prefect profile:
local Prefect server (http://127.0.0.1:4200) or Prefect Cloud
(after `prefect cloud login`).
"""

import argparse
import sys

from prefect_config import HOW_TO_FIX, prefect_api
from pipeline import telecom_churn_pipeline

DEPLOYMENT_NAME = "telecom-churn-every-2-minutes"


def main():
    parser = argparse.ArgumentParser(description="Telco churn DataOps pipeline")
    parser.add_argument("--once", action="store_true", help="run the flow once and exit")
    args = parser.parse_args()

    api_url, _ = prefect_api()
    if not api_url:
        print(HOW_TO_FIX)
        sys.exit(1)
    print(f"Using Prefect API: {api_url}")

    if args.once:
        telecom_churn_pipeline()
        return

    telecom_churn_pipeline.serve(
        name=DEPLOYMENT_NAME,
        interval=120,  # every 2 minutes
        description="Ingest -> profile -> clean/impute -> normalize -> bin -> encode -> "
                    "correlation -> feature importance -> charts -> publish. Runs every 2 minutes.",
        tags=["assignment-1", "dataops", "churn"],
        pause_on_shutdown=False,
    )


if __name__ == "__main__":
    main()
