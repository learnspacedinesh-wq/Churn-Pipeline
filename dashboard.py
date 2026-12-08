"""
Streamlit dashboard for the churn project.
All data comes from our FastAPI service (main.py), which itself reads the
pipeline output and the Prefect built-in REST API.

    streamlit run dashboard.py
"""

import os

import httpx
import pandas as pd
import streamlit as st

API = os.getenv("APP_API_URL", "http://127.0.0.1:8000").rstrip("/")

st.set_page_config(page_title="Telco Churn - DataOps Dashboard", page_icon="📉", layout="wide")


def get(path):
    r = httpx.get(f"{API}{path}", timeout=20)
    r.raise_for_status()
    return r.json()


def safe_get(path):
    try:
        return get(path), None
    except httpx.HTTPStatusError as e:
        try:
            return None, e.response.json().get("detail", str(e))
        except ValueError:
            return None, str(e)
    except httpx.HTTPError as e:
        return None, f"API not reachable at {API} ({e})"


def fmt_time(value):
    return value.replace("T", " ")[:19] if value else "-"


st.title("📉 Telco Customer Churn - DataOps Dashboard")
st.caption("Assignment 1 · AIMLCZG549 API-driven Cloud Native Solutions · "
           "Prefect pipeline scheduled every 2 minutes")

result, result_err = safe_get("/api/v1/results")

tab_app, tab_prep, tab_eda, tab_mon = st.tabs(
    ["🧭 Application details (APIs)", "🧹 Pre-processing (1.3)", "📊 EDA (1.4)", "🛰️ Monitoring & logs (1.5)"]
)

# ---------------------------------------------------------------------------
# Application details from Prefect built-in APIs (sub-objective 2)
# ---------------------------------------------------------------------------
with tab_app:
    details, err = safe_get("/api/v1/prefect/details")
    if err:
        st.error(f"Could not load Prefect details: {err}")
    elif not details.get("deployment"):
        st.warning(details.get("message", "Deployment not found"))
    else:
        dep, last, nxt, stats = (details["deployment"], details["latest_flow_run"] or {},
                                 details["next_scheduled_run"] or {}, details["run_statistics"])
        c = st.columns(4)
        c[0].metric("Flow", details["flow"]["name"])
        c[1].metric("Deployment", dep["name"])
        c[2].metric("Schedule", dep["schedule"].split(" (")[0])
        c[3].metric("Deployment status", f"{dep['status']}" + (" (paused)" if dep["paused"] else ""))
        c = st.columns(4)
        c[0].metric("Latest run", last.get("name", "-"), last.get("state", ""))
        c[1].metric("Next run at (UTC)", fmt_time(nxt.get("expected_start_time"))[11:] or "-")
        c[2].metric("Runs completed / finished", f"{stats['completed']} / {stats['finished_runs']}")
        c[3].metric("Success rate", f"{stats['success_rate_%']}%" if stats["success_rate_%"] is not None else "-")

        st.markdown(f"**Prefect:** {details['prefect_mode']} · version `{details['prefect_version']}` · "
                    f"[open Prefect dashboard]({details['prefect_dashboard']})")
        with st.expander("Raw response of GET /api/v1/prefect/details"):
            st.json(details)

    st.subheader("Trigger a run")
    if st.button("▶ Run pipeline now", type="primary"):
        try:
            r = httpx.post(f"{API}/api/v1/pipeline/run", timeout=20)
            if r.status_code == 202:
                st.success(f"HTTP 202 - run '{r.json()['flow_run']['name']}' created. "
                           "It will appear in Monitoring in a few seconds.")
            else:
                st.error(f"HTTP {r.status_code}: {r.text}")
        except httpx.HTTPError as e:
            st.error(str(e))

if result_err:
    for t in (tab_prep, tab_eda):
        with t:
            st.info(f"Pipeline results not available yet: {result_err}")

# ---------------------------------------------------------------------------
# 1.3 Pre-processing
# ---------------------------------------------------------------------------
if result:
    ds, pre = result["dataset"], result["preprocessing"]
    with tab_prep:
        c = st.columns(5)
        c[0].metric("Rows", f"{ds['rows']:,}")
        c[1].metric("Columns", ds["columns"])
        c[2].metric("Churn rate", f"{ds['churn_rate_%']}%")
        c[3].metric("Missing before", sum(pre["missing_values_before"].values()))
        c[4].metric("Missing after", pre["missing_values_after"])
        st.caption(f"Dataset: {ds['name']} - [{ds['source']}]({ds['source']}) · last run {fmt_time(result['generated_at'])} UTC")

        left, right = st.columns([1, 2])
        with left:
            st.markdown("**Data types (raw file)**")
            st.dataframe(pd.DataFrame(pre["dtypes"].items(), columns=["column", "dtype"]),
                         hide_index=True, height=420)
        with right:
            st.markdown("**Summary statistics - numeric**")
            st.dataframe(pd.DataFrame(pre["numeric_summary"]), hide_index=True)
            st.markdown("**Summary statistics - categorical**")
            st.dataframe(pd.DataFrame(pre["categorical_summary"]), hide_index=True, height=250)

        left, right = st.columns(2)
        with left:
            st.markdown("**Missing values & imputation**")
            st.write("Before cleaning:", pre["missing_values_before"] or "none")
            st.dataframe(pd.DataFrame(pre["imputation"]).T, width="stretch")
            st.write(f"Missing values after imputation: **{pre['missing_values_after']}**  ·  "
                     f"duplicate IDs: **{pre['duplicate_ids']}**")
        with right:
            st.markdown("**Normalization (Min-Max and Z-score) - before vs after**")
            st.dataframe(pd.DataFrame(pre["normalization"]), hide_index=True)

# ---------------------------------------------------------------------------
# 1.4 EDA
# ---------------------------------------------------------------------------
if result:
    eda = result["eda"]
    with tab_eda:
        st.markdown("#### Correlation")
        c1, c2 = st.columns(2)
        with c1:
            st.markdown("Numeric features vs churn (Pearson / point-biserial)")
            st.dataframe(pd.DataFrame(eda["numeric_vs_churn"]), hide_index=True)
        with c2:
            st.markdown("Categorical features vs churn (Cramér's V)")
            st.bar_chart(pd.DataFrame(eda["categorical_vs_churn"]).set_index("feature"), horizontal=True)

        st.markdown("#### Binning and encoding")
        c1, c2, c3 = st.columns(3)
        for col, key in zip((c1, c2), ("tenure_group", "charge_band")):
            with col:
                st.markdown(f"`{key}`")
                st.dataframe(pd.DataFrame(result["binning"][key]), hide_index=True)
        with c3:
            enc = result["encoding"]
            st.markdown(f"Label encoded: {', '.join(enc['label_encoded'])}")
            st.markdown(f"One-hot encoded: {', '.join(enc['one_hot_columns'])}")
            st.metric("Model features after encoding", enc["total_features"])

        st.markdown("#### Feature importance")
        fi = pd.DataFrame(result["feature_importance"])
        m = result["model"]["metrics"]
        c = st.columns(5)
        for col, k in zip(c, ["accuracy", "precision", "recall", "f1", "roc_auc"]):
            col.metric(k.upper(), f"{m[k]:.3f}")
        st.dataframe(fi, hide_index=True, width="stretch")

        st.markdown("#### Charts")
        charts = result["charts"]
        for i in range(0, len(charts), 2):
            cols = st.columns(2)
            for col, ch in zip(cols, charts[i:i + 2]):
                with col:
                    st.markdown(f"**{ch['title']}** · _{ch['type']}_")
                    try:
                        img = httpx.get(f"{API}/artifacts/{ch['file']}", timeout=20)
                        img.raise_for_status()
                        st.image(img.content)
                    except httpx.HTTPError:
                        st.info(f"{ch['file']} not available")

# ---------------------------------------------------------------------------
# 1.5 Monitoring: run history, task runs, logs (auto refresh)
# ---------------------------------------------------------------------------
with tab_mon:
    @st.fragment(run_every="30s")
    def monitoring():
        st.caption("This section refreshes itself every 30 seconds.")
        runs, err = safe_get("/api/v1/prefect/flow-runs?limit=15")
        if err:
            st.error(err)
            return
        if not runs:
            st.info("No flow runs yet.")
            return
        df = pd.DataFrame(runs)
        st.markdown("**Recent flow runs (from Prefect)**")
        st.dataframe(df[["name", "state", "start_time", "end_time", "duration_seconds", "auto_scheduled"]],
                     hide_index=True, width="stretch")

        history, _ = safe_get("/api/v1/history?limit=30")
        if history:
            h = pd.DataFrame(history).iloc[::-1]
            h["generated_at"] = pd.to_datetime(h["generated_at"])
            c1, c2 = st.columns(2)
            c1.markdown("Run duration (s)")
            c1.line_chart(h.set_index("generated_at")["duration_seconds"])
            c2.markdown("Missing values before vs after cleaning")
            c2.line_chart(h.set_index("generated_at")[["missing_before", "missing_after"]])

        names = {f"{r['name']} ({r['state']})": r["id"] for r in runs}
        choice = st.selectbox("Show steps and logs for run", list(names))
        detail, err = safe_get(f"/api/v1/prefect/flow-runs/{names[choice]}")
        if detail:
            st.markdown("**Task runs (pipeline steps)**")
            st.dataframe(pd.DataFrame(detail["task_runs"]), hide_index=True, width="stretch")
        logs, err = safe_get(f"/api/v1/prefect/logs?flow_run_id={names[choice]}&limit=200")
        if logs:
            st.markdown("**Activity log**")
            st.dataframe(pd.DataFrame(logs), hide_index=True, width="stretch", height=400)

    monitoring()
