"""
Telco Customer Churn - DataOps pipeline (AIMLCZG549 Assignment 1)

Each activity from 1.3 (pre-processing) and 1.4 (EDA) is a separate Prefect
task. The tasks are chained inside one flow `telecom_churn_pipeline`, and
run_pipeline.py deploys that flow on a 2 minute schedule.

Everything a run produces goes into output/ (csv, charts, latest.json) and every
log line goes to Prefect (cloud dashboard) and also to logs/pipeline.log.
"""

import json
import logging
import math
import os
import time
import warnings
from datetime import datetime, timezone
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # no GUI needed, we only save png files
warnings.filterwarnings("ignore", category=DeprecationWarning)
warnings.filterwarnings("ignore", category=PendingDeprecationWarning)

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns
from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from prefect.cache_policies import NO_CACHE
from prefect.context import get_run_context
from scipy.stats import chi2_contingency, pointbiserialr
from sklearn.ensemble import RandomForestClassifier
from sklearn.feature_selection import mutual_info_classif
from sklearn.metrics import (
    accuracy_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import MinMaxScaler, StandardScaler

BASE_DIR = Path(__file__).resolve().parent
DATA_PATH = Path(os.getenv("DATA_PATH", BASE_DIR / "data" / "telco_churn.csv"))
OUTPUT_DIR = Path(os.getenv("PIPELINE_OUTPUT_DIR", BASE_DIR / "output"))
LOG_FILE = Path(os.getenv("PIPELINE_LOG_FILE", BASE_DIR / "logs" / "pipeline.log"))

# Same dataset as Kaggle "blastchar/telco-customer-churn" (IBM sample data).
# Used only if the local csv is missing.
DATA_URL = (
    "https://raw.githubusercontent.com/IBM/telco-customer-churn-on-icp4d/"
    "master/data/Telco-Customer-Churn.csv"
)
KAGGLE_URL = "https://www.kaggle.com/datasets/blastchar/telco-customer-churn"

TARGET = "Churn"
NUMERIC_COLS = ["tenure", "MonthlyCharges", "TotalCharges"]
BINARY_COLS = ["gender", "SeniorCitizen", "Partner", "Dependents", "PhoneService", "PaperlessBilling"]
RANDOM_STATE = 42
BIN_ORDER = {
    "tenure_group": ["0-12 m", "13-24 m", "25-48 m", "49-72 m"],
    "charge_band": ["Low", "Medium", "High", "Very high"],
}
HISTORY_SIZE = 50


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------
def get_logger():
    """Prefect logger inside a run, normal python logger otherwise."""
    try:
        return get_run_logger()
    except Exception:
        return logging.getLogger("churn-pipeline")


def setup_file_logging():
    """Copy all Prefect flow/task logs into logs/pipeline.log as well."""
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s")
    for name in ("prefect.flow_runs", "prefect.task_runs", "churn-pipeline"):
        lg = logging.getLogger(name)
        already = any(
            isinstance(h, logging.FileHandler) and Path(h.baseFilename) == LOG_FILE.resolve()
            for h in lg.handlers
        )
        if not already:
            handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
            handler.setFormatter(fmt)
            lg.addHandler(handler)
        lg.setLevel(logging.INFO)


def to_json_safe(obj):
    """Convert numpy / NaN values so json.dumps does not fail."""
    if isinstance(obj, dict):
        return {str(k): to_json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_json_safe(v) for v in obj]
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        return None if math.isnan(obj) or math.isinf(obj) else round(float(obj), 4)
    if isinstance(obj, np.bool_):
        return bool(obj)
    return obj


def cramers_v(x, y):
    """Bias corrected Cramer's V between two categorical columns (0 = none, 1 = perfect)."""
    table = pd.crosstab(x, y)
    if min(table.shape) < 2:
        return 0.0
    chi2 = chi2_contingency(table, correction=False)[0]
    n = table.to_numpy().sum()
    phi2 = chi2 / n
    r, k = table.shape
    phi2corr = max(0, phi2 - ((k - 1) * (r - 1)) / (n - 1))
    rcorr = r - ((r - 1) ** 2) / (n - 1)
    kcorr = k - ((k - 1) ** 2) / (n - 1)
    denom = min(kcorr - 1, rcorr - 1)
    return 0.0 if denom <= 0 else float(np.sqrt(phi2corr / denom))


def save_fig(fig, name):
    fig.tight_layout()
    fig.savefig(OUTPUT_DIR / name, dpi=120, bbox_inches="tight")
    plt.close(fig)
    return name


# ---------------------------------------------------------------------------
# 1.2  Data ingestion
# ---------------------------------------------------------------------------
@task(name="ingest-data", retries=2, retry_delay_seconds=10, cache_policy=NO_CACHE)
def ingest_data():
    log = get_logger()
    if DATA_PATH.is_file():
        df = pd.read_csv(DATA_PATH)
        source = str(DATA_PATH.name)
    else:
        log.warning("Local file %s not found, downloading from public repo", DATA_PATH)
        df = pd.read_csv(DATA_URL)
        DATA_PATH.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(DATA_PATH, index=False)
        source = DATA_URL

    required = {"customerID", TARGET, *NUMERIC_COLS}
    missing_cols = required - set(df.columns)
    if missing_cols or df.empty:
        raise ValueError(f"Dataset check failed, missing columns: {missing_cols}")

    log.info("Ingested %d rows x %d columns from %s", df.shape[0], df.shape[1], source)
    return df


# ---------------------------------------------------------------------------
# 1.3  Pre-processing
# ---------------------------------------------------------------------------
@task(name="profile-data", cache_policy=NO_CACHE)
def profile_data(raw):
    """Summary statistics, data types and missing value check on the RAW data."""
    log = get_logger()

    dtypes = {col: str(t) for col, t in raw.dtypes.items()}
    log.info("Data types:\n%s", raw.dtypes.to_string())

    # TotalCharges comes in as text because of blank strings -> count those as missing too
    blanks = raw.apply(lambda s: s.astype(str).str.strip().eq("").sum())
    nulls = raw.isna().sum()
    missing = (nulls + blanks)
    missing = {col: int(v) for col, v in missing.items() if v > 0}
    log.info("Missing values (NaN + blank strings) per column: %s", missing or "none")

    numeric_view = raw.copy()
    numeric_view["TotalCharges"] = pd.to_numeric(numeric_view["TotalCharges"], errors="coerce")
    num_stats = numeric_view[["SeniorCitizen", *NUMERIC_COLS]].describe().T
    num_stats["skew"] = numeric_view[["SeniorCitizen", *NUMERIC_COLS]].skew()
    cat_stats = raw.drop(columns=["customerID"]).select_dtypes(exclude="number").describe().T
    log.info("Summary statistics (numeric):\n%s", num_stats.round(2).to_string())
    log.info("Summary statistics (categorical):\n%s", cat_stats.to_string())

    duplicates = int(raw.duplicated(subset=["customerID"]).sum())
    log.info("Duplicate customer IDs: %d", duplicates)

    return {
        "rows": int(raw.shape[0]),
        "columns": int(raw.shape[1]),
        "dtypes": dtypes,
        "missing_values_before": missing,
        "duplicate_ids": duplicates,
        "numeric_summary": num_stats.round(3).reset_index(names="column").to_dict("records"),
        "categorical_summary": cat_stats.reset_index(names="column").astype(str).to_dict("records"),
    }


@task(name="clean-and-impute", cache_policy=NO_CACHE)
def clean_and_impute(raw):
    """Fix data types, drop the ID column and impute missing values."""
    log = get_logger()
    df = raw.drop(columns=["customerID"]).drop_duplicates().copy()
    df["TotalCharges"] = pd.to_numeric(df["TotalCharges"].astype(str).str.strip(), errors="coerce")

    imputation = {}
    for col in df.select_dtypes(include="number").columns:
        n_missing = int(df[col].isna().sum())
        if n_missing:
            median = float(df[col].median())
            df[col] = df[col].fillna(median)
            imputation[col] = {"missing": n_missing, "strategy": "median", "value": round(median, 3)}
            log.info("Imputed %d missing values in %s with median %.2f", n_missing, col, median)

    for col in df.select_dtypes(exclude="number").columns:
        n_missing = int(df[col].isna().sum())
        if n_missing:
            mode = df[col].mode().iloc[0]
            df[col] = df[col].fillna(mode)
            imputation[col] = {"missing": n_missing, "strategy": "mode", "value": str(mode)}
            log.info("Imputed %d missing values in %s with mode %s", n_missing, col, mode)

    if not set(df[TARGET].unique()) <= {"Yes", "No"}:
        raise ValueError("Churn column should only have Yes / No")

    remaining = int(df.isna().sum().sum())
    log.info("Cleaning done: %d rows kept, missing values remaining = %d", len(df), remaining)
    df.to_csv(OUTPUT_DIR / "cleaned_data.csv", index=False)
    return df, {"imputation": imputation, "missing_values_after": remaining, "rows_after_cleaning": len(df)}


@task(name="normalize-data", cache_policy=NO_CACHE)
def normalize_data(df):
    """Min-Max scaling to [0,1] and Z-score standardisation of the numeric columns."""
    log = get_logger()
    minmax = pd.DataFrame(MinMaxScaler().fit_transform(df[NUMERIC_COLS]),
                          columns=[c + "_minmax" for c in NUMERIC_COLS], index=df.index)
    zscore = pd.DataFrame(StandardScaler().fit_transform(df[NUMERIC_COLS]),
                          columns=[c + "_zscore" for c in NUMERIC_COLS], index=df.index)
    normalized = pd.concat([df[NUMERIC_COLS], minmax, zscore], axis=1)
    normalized.to_csv(OUTPUT_DIR / "normalized_data.csv", index=False)

    rows = []
    for col in NUMERIC_COLS:
        for kind, series in (("original", df[col]), ("min-max", minmax[col + "_minmax"]),
                             ("z-score", zscore[col + "_zscore"])):
            rows.append({"column": col, "method": kind, "min": series.min(), "max": series.max(),
                         "mean": series.mean(), "std": series.std()})
    stats = pd.DataFrame(rows).round(3)
    log.info("Normalization (before vs after):\n%s", stats.to_string(index=False))
    return zscore, stats.to_dict("records")


# ---------------------------------------------------------------------------
# 1.4  Exploratory data analysis
# ---------------------------------------------------------------------------
@task(name="bin-features", cache_policy=NO_CACHE)
def bin_features(df):
    """Binning: tenure into business-defined groups, MonthlyCharges into quartiles."""
    log = get_logger()
    df = df.copy()
    df["tenure_group"] = pd.cut(df["tenure"], bins=[-1, 12, 24, 48, 72],
                                labels=["0-12 m", "13-24 m", "25-48 m", "49-72 m"]).astype(str)
    df["charge_band"] = pd.qcut(df["MonthlyCharges"], q=4,
                                labels=["Low", "Medium", "High", "Very high"]).astype(str)

    churn_flag = df[TARGET].eq("Yes")
    bins = {}
    for col in ("tenure_group", "charge_band"):
        summary = (pd.DataFrame({"customers": df[col].value_counts(),
                                 "churn_rate_%": churn_flag.groupby(df[col]).mean() * 100})
                   .reindex(BIN_ORDER[col]).round(2))
        bins[col] = summary.reset_index(names="bin").to_dict("records")
        log.info("Binning %s:\n%s", col, summary.to_string())
    return df, bins


@task(name="encode-features", cache_policy=NO_CACHE)
def encode_features(df, scaled_numeric):
    """Label encoding for binary columns, one-hot encoding for multi-class columns."""
    log = get_logger()
    encoded = pd.DataFrame(index=df.index)
    label_maps = {}
    for col in BINARY_COLS + [TARGET]:
        if not pd.api.types.is_numeric_dtype(df[col]):
            classes = sorted(df[col].unique())
            mapping = {"No": 0, "Yes": 1} if set(classes) == {"No", "Yes"} else {c: i for i, c in enumerate(classes)}
            encoded[col] = df[col].map(mapping)
            label_maps[col] = mapping
        else:
            encoded[col] = df[col]

    multi_cols = [c for c in df.select_dtypes(exclude="number").columns
                  if c not in BINARY_COLS + [TARGET]]
    one_hot = pd.get_dummies(df[multi_cols], prefix=multi_cols, dtype=int)
    encoded = pd.concat([scaled_numeric, encoded, one_hot], axis=1)
    encoded.to_csv(OUTPUT_DIR / "encoded_features.csv", index=False)

    log.info("Label encoded %d binary columns, one-hot encoded %d columns -> %d model features",
             len(label_maps), len(multi_cols), encoded.shape[1] - 1)
    return encoded, {"label_encoded": label_maps, "one_hot_columns": multi_cols,
                     "total_features": int(encoded.shape[1] - 1)}


@task(name="correlation-analysis", cache_policy=NO_CACHE)
def correlation_analysis(df):
    """Pearson (numeric), point-biserial (numeric vs churn) and Cramer's V (categorical)."""
    log = get_logger()
    churn = df[TARGET].map({"No": 0, "Yes": 1})

    num = df[["SeniorCitizen", *NUMERIC_COLS]].copy()
    num["Churn"] = churn
    pearson = num.corr(method="pearson")
    spearman = num.corr(method="spearman")
    pearson.round(4).to_csv(OUTPUT_DIR / "correlation_matrix.csv")

    numeric_vs_churn = []
    for col in NUMERIC_COLS + ["SeniorCitizen"]:
        r, p = pointbiserialr(df[col], churn)
        numeric_vs_churn.append({"feature": col, "point_biserial_r": r, "p_value": p})

    cat_cols = [c for c in df.select_dtypes(exclude="number").columns if c != TARGET]
    cat_vs_churn = sorted(
        ({"feature": c, "cramers_v": cramers_v(df[c], df[TARGET])} for c in cat_cols),
        key=lambda d: d["cramers_v"], reverse=True,
    )
    # categorical vs categorical matrix (used for the heatmap)
    cat_matrix = pd.DataFrame(index=cat_cols + [TARGET], columns=cat_cols + [TARGET], dtype=float)
    for a in cat_matrix.index:
        for b in cat_matrix.columns:
            cat_matrix.loc[a, b] = 1.0 if a == b else cramers_v(df[a], df[b])

    log.info("Pearson correlation matrix:\n%s", pearson.round(3).to_string())
    log.info("Top categorical associations with churn (Cramer's V): %s",
             ", ".join(f"{d['feature']}={d['cramers_v']:.3f}" for d in cat_vs_churn[:5]))
    strong = [(a, b, round(float(pearson.loc[a, b]), 3)) for i, a in enumerate(pearson.index)
              for b in pearson.columns[i + 1:] if abs(pearson.loc[a, b]) >= 0.5]
    log.info("Strongly correlated numeric pairs (|r| >= 0.5): %s", strong)

    return {
        "pearson": pearson,
        "spearman": spearman,
        "cramers_matrix": cat_matrix,
        "numeric_vs_churn": numeric_vs_churn,
        "categorical_vs_churn": cat_vs_churn,
        "strong_pairs": [{"pair": f"{a} ~ {b}", "r": r} for a, b, r in strong],
    }


@task(name="feature-importance", cache_policy=NO_CACHE)
def feature_importance(encoded):
    """Random Forest importance + mutual information, with a quick baseline model score."""
    log = get_logger()
    X = encoded.drop(columns=[TARGET])
    y = encoded[TARGET]
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, stratify=y, random_state=RANDOM_STATE)

    rf = RandomForestClassifier(n_estimators=200, max_depth=10, min_samples_leaf=5,
                                class_weight="balanced", random_state=RANDOM_STATE, n_jobs=-1)
    rf.fit(X_train, y_train)
    pred = rf.predict(X_test)
    proba = rf.predict_proba(X_test)[:, 1]

    mi = mutual_info_classif(X, y, random_state=RANDOM_STATE)
    importance = (pd.DataFrame({"feature": X.columns, "rf_importance": rf.feature_importances_,
                                "mutual_info": mi})
                  .sort_values("rf_importance", ascending=False).reset_index(drop=True))
    importance.round(5).to_csv(OUTPUT_DIR / "feature_importance.csv", index=False)

    metrics = {
        "accuracy": accuracy_score(y_test, pred),
        "precision": precision_score(y_test, pred),
        "recall": recall_score(y_test, pred),
        "f1": f1_score(y_test, pred),
        "roc_auc": roc_auc_score(y_test, proba),
        "train_rows": int(len(X_train)),
        "test_rows": int(len(X_test)),
        "confusion_matrix": confusion_matrix(y_test, pred).tolist(),
    }
    log.info("Top 5 features (RF): %s", ", ".join(importance["feature"].head(5)))
    log.info("Baseline RandomForest -> accuracy %.3f | recall %.3f | F1 %.3f | ROC-AUC %.3f",
             metrics["accuracy"], metrics["recall"], metrics["f1"], metrics["roc_auc"])
    return importance, metrics


@task(name="visualize-data", cache_policy=NO_CACHE)
def visualize_data(df, corr, importance):
    """Univariate and bivariate charts saved as png in output/."""
    log = get_logger()
    sns.set_theme(style="whitegrid")
    palette = {"No": "#4C72B0", "Yes": "#DD8452"}
    charts = []

    # ---------------- univariate ----------------
    fig, ax = plt.subplots(figsize=(5, 4))
    counts = df[TARGET].value_counts()
    ax.bar(counts.index, counts.values, color=[palette[k] for k in counts.index])
    for i, v in enumerate(counts.values):
        ax.text(i, v + 50, f"{v} ({v / counts.sum():.1%})", ha="center")
    ax.set(title="Target distribution - Churn", xlabel="Churn", ylabel="Customers")
    charts.append(("univariate", "Churn distribution", save_fig(fig, "churn_distribution.png")))

    fig, axes = plt.subplots(1, 3, figsize=(14, 4))
    for ax, col in zip(axes, NUMERIC_COLS):
        sns.histplot(df[col], bins=30, kde=True, ax=ax, color="#4C72B0")
        ax.set_title(f"Distribution of {col}")
    charts.append(("univariate", "Numeric distributions (histogram + KDE)",
                   save_fig(fig, "numeric_distributions.png")))

    fig, axes = plt.subplots(1, 3, figsize=(14, 3.5))
    for ax, col in zip(axes, NUMERIC_COLS):
        sns.boxplot(x=df[col], ax=ax, color="#8fbcd4")
        ax.set_title(f"Box plot of {col} (outlier check)")
    charts.append(("univariate", "Numeric box plots", save_fig(fig, "numeric_boxplots.png")))

    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    for ax, col in zip(axes, ["Contract", "InternetService", "PaymentMethod"]):
        order = df[col].value_counts().index
        sns.countplot(y=df[col], order=order, ax=ax, color="#55A868")
        ax.set(title=f"Customers by {col}", xlabel="Customers", ylabel="")
    charts.append(("univariate", "Categorical counts", save_fig(fig, "categorical_counts.png")))

    # ---------------- bivariate ----------------
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    sns.kdeplot(data=df, x="MonthlyCharges", hue=TARGET, fill=True, common_norm=False,
                palette=palette, ax=axes[0])
    axes[0].set_title("Monthly charges vs Churn")
    sns.boxplot(data=df, x=TARGET, y="tenure", hue=TARGET, palette=palette, legend=False, ax=axes[1])
    axes[1].set_title("Tenure (months) vs Churn")
    charts.append(("bivariate", "Monthly charges and tenure by churn",
                   save_fig(fig, "charges_tenure_by_churn.png")))

    fig, axes = plt.subplots(1, 3, figsize=(16, 4))
    for ax, col in zip(axes, ["Contract", "tenure_group", "charge_band"]):
        rate = df.groupby(col)[TARGET].apply(lambda s: (s == "Yes").mean() * 100)
        rate = rate.reindex(BIN_ORDER[col]) if col in BIN_ORDER else rate.sort_values(ascending=False)
        sns.barplot(x=rate.index, y=rate.values, ax=ax, color="#C44E52")
        ax.set(title=f"Churn rate by {col}", xlabel="", ylabel="Churn rate (%)")
        ax.tick_params(axis="x", rotation=15)
    charts.append(("bivariate", "Churn rate by contract and bins",
                   save_fig(fig, "churn_rate_by_category.png")))

    fig, axes = plt.subplots(1, 2, figsize=(14, 4))
    for ax, col in zip(axes, ["InternetService", "PaymentMethod"]):
        ct = pd.crosstab(df[col], df[TARGET], normalize="index") * 100
        ct.plot(kind="barh", stacked=True, color=[palette["No"], palette["Yes"]], ax=ax)
        ax.set(title=f"{col} vs Churn (stacked %)", xlabel="% of customers", ylabel="")
        ax.legend(title="Churn", loc="lower right")
    charts.append(("bivariate", "Internet service and payment method vs churn",
                   save_fig(fig, "service_payment_vs_churn.png")))

    fig, ax = plt.subplots(figsize=(7, 5))
    sns.scatterplot(data=df.sample(min(2000, len(df)), random_state=1), x="tenure", y="TotalCharges",
                    hue=TARGET, palette=palette, alpha=0.6, s=18, ax=ax)
    ax.set_title("Tenure vs TotalCharges (coloured by churn)")
    charts.append(("bivariate", "Tenure vs TotalCharges scatter", save_fig(fig, "tenure_vs_totalcharges.png")))

    fig, axes = plt.subplots(1, 2, figsize=(15, 6), gridspec_kw={"width_ratios": [1, 1.6]})
    sns.heatmap(corr["pearson"], annot=True, fmt=".2f", cmap="coolwarm", center=0, ax=axes[0])
    axes[0].set_title("Pearson correlation (numeric)")
    sns.heatmap(corr["cramers_matrix"].astype(float), cmap="YlOrRd", vmin=0, vmax=1, ax=axes[1],
                cbar_kws={"label": "Cramer's V"})
    axes[1].set_title("Cramer's V (categorical associations)")
    charts.append(("bivariate", "Correlation heatmaps", save_fig(fig, "correlation_heatmap.png")))

    fig, axes = plt.subplots(1, 2, figsize=(15, 6))
    top = importance.head(15)
    sns.barplot(data=top, x="rf_importance", y="feature", ax=axes[0], color="#4C72B0")
    axes[0].set(title="Random Forest feature importance (top 15)", xlabel="importance", ylabel="")
    top_mi = importance.sort_values("mutual_info", ascending=False).head(15)
    sns.barplot(data=top_mi, x="mutual_info", y="feature", ax=axes[1], color="#8172B3")
    axes[1].set(title="Mutual information with churn (top 15)", xlabel="mutual information", ylabel="")
    charts.append(("feature importance", "Feature importance", save_fig(fig, "feature_importance.png")))

    log.info("Saved %d charts to %s", len(charts), OUTPUT_DIR)
    return [{"type": t, "title": title, "file": f} for t, title, f in charts]


# ---------------------------------------------------------------------------
# publish results (json for the API + artifacts for the Prefect dashboard)
# ---------------------------------------------------------------------------
@task(name="publish-results", cache_policy=NO_CACHE)
def publish_results(summary):
    log = get_logger()
    (OUTPUT_DIR / "latest.json").write_text(json.dumps(to_json_safe(summary), indent=2), encoding="utf-8")

    history_file = OUTPUT_DIR / "run_history.json"
    history = json.loads(history_file.read_text(encoding="utf-8")) if history_file.exists() else []
    history.append({
        "generated_at": summary["generated_at"],
        "flow_run_id": summary.get("prefect_flow_run_id"),
        "flow_run_name": summary.get("prefect_flow_run_name"),
        "records": summary["dataset"]["rows"],
        "missing_before": sum(summary["preprocessing"]["missing_values_before"].values()),
        "missing_after": summary["preprocessing"]["missing_values_after"],
        "roc_auc": round(summary["model"]["metrics"]["roc_auc"], 4),
        "duration_seconds": summary["duration_seconds"],
    })
    history_file.write_text(json.dumps(history[-HISTORY_SIZE:], indent=2), encoding="utf-8")

    # artifacts show up in the Prefect UI / Prefect Cloud under "Artifacts"
    try:
        m = summary["model"]["metrics"]
        create_markdown_artifact(
            key="churn-run-summary",
            description="Summary of the latest churn pipeline run",
            markdown=(
                "## Telco churn pipeline - run summary\n"
                f"* Rows ingested: **{summary['dataset']['rows']}**\n"
                f"* Missing before / after imputation: **{sum(summary['preprocessing']['missing_values_before'].values())} / "
                f"{summary['preprocessing']['missing_values_after']}**\n"
                f"* Encoded model features: **{summary['encoding']['total_features']}**\n"
                f"* Top churn driver (Cramer's V): **{summary['eda']['categorical_vs_churn'][0]['feature']}**\n"
                f"* Baseline RF: accuracy {m['accuracy']:.3f}, recall {m['recall']:.3f}, ROC-AUC {m['roc_auc']:.3f}\n"
                f"* Charts generated: {len(summary['charts'])}\n"
            ),
        )
        create_table_artifact(
            key="churn-summary-statistics",
            table=to_json_safe(summary["preprocessing"]["numeric_summary"]),
            description="Summary statistics of numeric columns",
        )
        create_table_artifact(
            key="churn-feature-importance",
            table=to_json_safe(summary["feature_importance"][:10]),
            description="Top 10 features by Random Forest importance",
        )
    except Exception as exc:  # artifacts are nice to have, never fail the run for them
        log.warning("Could not create Prefect artifacts: %s", exc)

    log.info("Results written to latest.json, run history has %d entries", min(len(history), HISTORY_SIZE))


# ---------------------------------------------------------------------------
# the flow
# ---------------------------------------------------------------------------
@flow(name="telecom-customer-churn-analysis", log_prints=True)
def telecom_churn_pipeline():
    setup_file_logging()
    log = get_run_logger()
    start = time.perf_counter()
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    log.info("==== Churn pipeline started ====")

    raw = ingest_data()
    profile = profile_data(raw)
    cleaned, cleaning = clean_and_impute(raw)
    scaled, normalization = normalize_data(cleaned)
    binned, bins = bin_features(cleaned)
    encoded, encoding = encode_features(binned, scaled)
    corr = correlation_analysis(binned)
    importance, metrics = feature_importance(encoded)
    charts = visualize_data(binned, corr, importance)

    try:
        ctx = get_run_context()
        run_id, run_name = str(ctx.flow_run.id), ctx.flow_run.name
    except Exception:
        run_id, run_name = None, None

    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "prefect_flow_run_id": run_id,
        "prefect_flow_run_name": run_name,
        "dataset": {
            "name": "Telco Customer Churn (IBM sample, also on Kaggle)",
            "source": KAGGLE_URL,
            "mirror": DATA_URL,
            "rows": profile["rows"],
            "columns": profile["columns"],
            "target": TARGET,
            "churn_rate_%": round((cleaned[TARGET] == "Yes").mean() * 100, 2),
        },
        "preprocessing": {
            "dtypes": profile["dtypes"],
            "missing_values_before": profile["missing_values_before"],
            "duplicate_ids": profile["duplicate_ids"],
            "imputation": cleaning["imputation"],
            "missing_values_after": cleaning["missing_values_after"],
            "rows_after_cleaning": cleaning["rows_after_cleaning"],
            "numeric_summary": profile["numeric_summary"],
            "categorical_summary": profile["categorical_summary"],
            "normalization": normalization,
        },
        "encoding": encoding,
        "binning": bins,
        "eda": {
            "pearson_with_churn": corr["pearson"]["Churn"].drop("Churn").to_dict(),
            "spearman_with_churn": corr["spearman"]["Churn"].drop("Churn").to_dict(),
            "numeric_vs_churn": corr["numeric_vs_churn"],
            "categorical_vs_churn": corr["categorical_vs_churn"],
            "strong_numeric_pairs": corr["strong_pairs"],
        },
        "feature_importance": importance.head(20).to_dict("records"),
        "model": {"name": "RandomForestClassifier (200 trees, max_depth 10, balanced)",
                  "metrics": metrics},
        "charts": charts,
        "duration_seconds": round(time.perf_counter() - start, 2),
    }
    publish_results(summary)
    log.info("==== Churn pipeline finished in %.1f s ====", summary["duration_seconds"])
    return to_json_safe(summary)


if __name__ == "__main__":
    telecom_churn_pipeline()
