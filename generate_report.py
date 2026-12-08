"""
Builds the assignment report (<group_id>.docx) from
  * output/latest.json              (results of the latest pipeline run)
  * evidence/api_test_results.json  (output of scripts/smoke_test.py)
  * evidence/*.png                  (our screenshots)
  * report_config.json              (group id, members, contribution)

    python generate_report.py
"""

import json
from pathlib import Path

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor

BASE = Path(__file__).resolve().parent
OUT = BASE / "output"
EVIDENCE = BASE / "evidence"
BLUE = RGBColor(0x1F, 0x4E, 0x79)

# (file in evidence/, caption, what to capture)
SCREENSHOTS = {
    "prefect_deployment": ("01_prefect_deployment.png", "Prefect Cloud - deployment with the 2 minute schedule and its runs",
                           "Prefect Cloud > Deployments > telecom-churn-every-2-minutes (schedule 'Every 2 minutes' + run list)"),
    "prefect_graph": ("02_prefect_flow_run_graph.png", "Prefect Cloud - one flow run with the 10 pipeline tasks",
                      "Prefect Cloud > Runs > open a Completed run (task graph / task runs)"),
    "prefect_logs": ("03_prefect_logs.png", "Prefect Cloud - activity logs of a run",
                     "Same run > Logs tab"),
    "prefect_artifacts": ("04_prefect_artifacts.png", "Prefect Cloud - artifacts published by the pipeline",
                          "Prefect Cloud > Artifacts > churn-run-summary / churn-summary-statistics"),
    "dash_app": ("05_dashboard_app_details.png", "Streamlit dashboard - application details read through the APIs",
                 "Streamlit tab 'Application details (APIs)'"),
    "dash_prep": ("06_dashboard_preprocessing.png", "Streamlit dashboard - pre-processing tab",
                  "Streamlit tab 'Pre-processing (1.3)'"),
    "dash_eda": ("07_dashboard_eda.png", "Streamlit dashboard - EDA tab",
                 "Streamlit tab 'EDA (1.4)'"),
    "dash_mon": ("08_dashboard_monitoring.png", "Streamlit dashboard - monitoring (runs, task runs, logs)",
                 "Streamlit tab 'Monitoring & logs (1.5)'"),
    "swagger": ("09_swagger_details.png", "Swagger UI - GET /api/v1/prefect/details returning HTTP 200",
                "http://127.0.0.1:8000/docs > /api/v1/prefect/details > Try it out > Execute"),
    "postman_ok": ("10_postman_details.png", "Postman - request, response body, status 200 and test results",
                   "Postman: '1. Application API' > Application details (Prefect) > Send"),
    "postman_runner": ("11_postman_runner.png", "Postman collection runner - all requests and status code tests",
                       "Postman: Run collection > summary page"),
    "postman_neg": ("12_postman_negative.png", "Postman - negative test returning 404 / 422",
                    "Postman: '2. Negative tests' > any request > Send"),
    "postman_prefect": ("13_postman_prefect_direct.png", "Postman - Prefect built-in REST API called directly",
                        "Postman: '3. Prefect built-in REST API' > deployments filter > Send"),
}


# ---------------------------------------------------------------------------
def load(path, default=None):
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else default


def shade(cell, color):
    tc_pr = cell._tc.get_or_add_tcPr()
    shd = OxmlElement("w:shd")
    shd.set(qn("w:val"), "clear")
    shd.set(qn("w:color"), "auto")
    shd.set(qn("w:fill"), color)
    tc_pr.append(shd)


def table(doc, header, rows, widths=None, font=9):
    t = doc.add_table(rows=1, cols=len(header))
    t.style = "Table Grid"
    t.alignment = WD_TABLE_ALIGNMENT.CENTER
    for cell, text in zip(t.rows[0].cells, header):
        cell.text = ""
        run = cell.paragraphs[0].add_run(str(text))
        run.bold = True
        run.font.size = Pt(font)
        shade(cell, "D9E2F3")
    for row in rows:
        cells = t.add_row().cells
        for cell, text in zip(cells, row):
            cell.text = ""
            cell.paragraphs[0].add_run(str(text)).font.size = Pt(font)
    if widths:
        for row in t.rows:
            for cell, w in zip(row.cells, widths):
                cell.width = Inches(w)
    doc.add_paragraph()
    return t


def para(doc, text, bold_prefix=None, style=None):
    p = doc.add_paragraph(style=style)
    if bold_prefix:
        p.add_run(bold_prefix).bold = True
    p.add_run(text)
    return p


def bullet(doc, text, bold_prefix=None):
    return para(doc, text, bold_prefix, style="List Bullet")


def code(doc, text):
    p = doc.add_paragraph()
    run = p.add_run(text)
    run.font.name = "Consolas"
    run.font.size = Pt(8.5)
    p.paragraph_format.left_indent = Inches(0.3)
    return p


def figure(doc, path, caption, width=6.3):
    doc.add_picture(str(path), width=Inches(width))
    doc.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER
    c = doc.add_paragraph(caption)
    c.alignment = WD_ALIGN_PARAGRAPH.CENTER
    c.runs[0].italic = True
    c.runs[0].font.size = Pt(9)


def screenshot(doc, key, missing):
    file, caption, how = SCREENSHOTS[key]
    path = EVIDENCE / file
    if path.is_file():
        figure(doc, path, f"Screenshot: {caption}")
    else:
        missing.append((file, how))
        p = doc.add_paragraph()
        r = p.add_run(f"[ Screenshot {file} : {how} ]")
        r.bold = True
        r.font.color.rgb = RGBColor(0xC0, 0x00, 0x00)


def chart(doc, res, file, caption):
    if (OUT / file).is_file():
        figure(doc, OUT / file, caption)


# ---------------------------------------------------------------------------
def build():
    cfg = load(BASE / "report_config.json", {})
    res = load(OUT / "latest.json")
    if not res:
        raise SystemExit("output/latest.json not found - run the pipeline first.")
    api = load(EVIDENCE / "api_test_results.json", {})
    missing = []

    ds, pre, eda, mdl = res["dataset"], res["preprocessing"], res["eda"], res["model"]["metrics"]
    group_id = cfg.get("group_id", "GROUP")

    doc = Document()
    sec = doc.sections[0]
    for side in ("left_margin", "right_margin"):
        setattr(sec, side, Inches(0.9))
    sec.top_margin = sec.bottom_margin = Inches(0.8)
    doc.styles["Normal"].font.name = "Calibri"
    doc.styles["Normal"].font.size = Pt(10.5)
    for s in ("Heading 1", "Heading 2", "Heading 3"):
        doc.styles[s].font.color.rgb = BLUE
    sec.header.paragraphs[0].text = f"AIMLCZG549 API-driven Cloud Native Solutions | Assignment 1 | {group_id}"
    sec.header.paragraphs[0].runs[0].font.size = Pt(8)
    sec.footer.paragraphs[0].text = "Telco Customer Churn - Cloud based DataOps pipeline"
    sec.footer.paragraphs[0].runs[0].font.size = Pt(8)

    # ---------------- title page ----------------
    for _ in range(3):
        doc.add_paragraph()
    for text, size, bold in [("BIRLA INSTITUTE OF TECHNOLOGY AND SCIENCE, PILANI", 13, True),
                             ("WILP - M.Tech AI & ML", 12, False),
                             ("AIMLCZG549 - API-driven Cloud Native Solutions", 13, True),
                             ("Assignment I", 20, True),
                             ("Telco Customer Churn Analytics:\nA Cloud based DataOps Pipeline with API Access", 16, True),
                             (f"Group ID: {group_id}", 13, True)]:
        p = doc.add_paragraph()
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        r = p.add_run(text)
        r.font.size, r.bold = Pt(size), bold
        if size >= 16:
            r.font.color.rgb = BLUE
    doc.add_paragraph()
    members = cfg.get("members", [])
    table(doc, ["#", "Name", "BITS ID"], [[i + 1, m["name"], m["bits_id"]] for i, m in enumerate(members)],
          widths=[0.4, 3.0, 2.0], font=10.5)
    if cfg.get("submission_date"):
        p = doc.add_paragraph(f"Date of submission: {cfg['submission_date']}")
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    doc.add_page_break()

    # ---------------- contents ----------------
    doc.add_heading("Contents", 1)
    for line in ["1. Introduction and Architecture", "2. Business Understanding (1.1)", "3. Data Ingestion (1.2)",
                 "4. Data Pre-processing (1.3)", "5. Exploratory Data Analysis (1.4)", "6. DataOps - Workflow, Schedule, Logging and Cloud Dashboard (1.5)",
                 "7. API Access (Sub-objective 2: 3.1, 3.2, 3.3)", "8. Conclusion", "9. Contribution of Group Members",
                 "Appendix - How to run the project"]:
        doc.add_paragraph(line)
    doc.add_page_break()

    # ---------------- 1. intro ----------------
    doc.add_heading("1. Introduction and Architecture", 1)
    para(doc, "The aim of this assignment is to build a cloud based data science application which (a) runs a data "
              "pipeline for ingestion, pre-processing, EDA and monitoring, and (b) lets us read the important application "
              "details through APIs. We picked customer churn prediction for a telecom company as our use case.")
    para(doc, "Tools used: ", None)
    for k, v in [("Python 3.11, pandas, scikit-learn, scipy, seaborn/matplotlib", " - data processing, EDA and charts"),
                 ("Prefect 3 + Prefect Cloud", " - workflow orchestration, 2-minute schedule, logs and cloud dashboard"),
                 ("FastAPI", " - our REST API on top of the pipeline output and the Prefect built-in REST API"),
                 ("Streamlit", " - application dashboard"),
                 ("Postman, Swagger UI, httpx script", " - API testing"),
                 ("Docker / Docker Compose", " - containerised version of the services")]:
        bullet(doc, v, k)
    doc.add_heading("Architecture", 2)
    code(doc,
         "  Kaggle/IBM CSV --> [ Prefect flow: 10 tasks ] --runs, logs, artifacts--> PREFECT CLOUD (dashboard)\n"
         "                         | every 120 s                                        ^\n"
         "                         v                                                    | Prefect REST API\n"
         "               output/ (json, csv, png)  <------  FastAPI service  -----------+\n"
         "                                                     ^        ^\n"
         "                                     Streamlit dashboard    Postman / Swagger")
    para(doc, "run_pipeline.py registers the flow as a deployment with a 120 second interval. Every run writes its "
              "results to the output folder and sends all its logs to Prefect Cloud. The FastAPI service reads the latest "
              "results and also calls the Prefect built-in REST API to get the flow, deployment, schedule, run and log "
              "details. The Streamlit dashboard only talks to our FastAPI service.")

    # ---------------- 2. business ----------------
    doc.add_heading("2. Business Understanding (1.1)", 1)
    para(doc, "Customer churn is when a customer stops using the company's service. For a telecom operator churn directly "
              "reduces monthly recurring revenue, and getting a new customer usually costs much more than keeping an "
              f"existing one. In our dataset {ds['churn_rate_%']}% of the customers have left, which is a big share.")
    para(doc, "Which customer, service and billing characteristics are associated with churn, and which customers "
              "should the retention team focus on?", "Business problem: ")
    para(doc, "Data science objective: ", None).runs[0].bold = True
    for t in ["Prepare a clean, analysis-ready version of the customer data automatically.",
              "Find the features most related to churn using correlation, association measures and feature importance.",
              "Run the whole process on a schedule, monitor every run on a cloud dashboard and expose the results through APIs."]:
        bullet(doc, t)
    para(doc, "Success criteria: pipeline runs every 2 minutes without failures, 0 missing values after cleaning, and a "
              "clear ranked list of churn drivers that the business can act on.")

    # ---------------- 3. ingestion ----------------
    doc.add_heading("3. Data Ingestion (1.2)", 1)
    table(doc, ["Item", "Value"], [
        ["Dataset", ds["name"]],
        ["Source (public repository)", ds["source"]],
        ["Mirror used for automatic download", ds["mirror"]],
        ["Records x columns", f"{ds['rows']:,} x {ds['columns']}"],
        ["Target", f"{ds['target']} (Yes / No) - churn rate {ds['churn_rate_%']}%"],
        ["Local copy", "data/telco_churn.csv"],
    ], widths=[2.0, 4.6])
    para(doc, "Each row is one customer. Columns cover demographics (gender, SeniorCitizen, Partner, Dependents), account "
              "details (tenure, Contract, PaperlessBilling, PaymentMethod, MonthlyCharges, TotalCharges) and the services "
              "the customer has (phone, multiple lines, internet type, online security, backup, device protection, tech "
              "support, streaming TV / movies). With 7,043 records the dataset is large enough for a meaningful experiment.")
    para(doc, "The ingest-data task reads the local CSV; if the file is not there it downloads it from the public mirror and "
              "saves it. It then validates that the required columns exist and the file is not empty. The task has 2 "
              "automatic retries, so a temporary network problem does not fail the run.")

    # ---------------- 4. preprocessing ----------------
    doc.add_heading("4. Data Pre-processing (1.3)", 1)
    doc.add_heading("4.1 Data types", 2)
    dt = list(pre["dtypes"].items())
    half = (len(dt) + 1) // 2
    rows = [[a[0], a[1], b[0] if b else "", b[1] if b else ""] for a, b in
            zip(dt[:half], dt[half:] + [None] * (half - len(dt[half:])))]
    table(doc, ["Column", "dtype", "Column", "dtype"], rows, widths=[1.8, 1.2, 1.8, 1.2])
    para(doc, "TotalCharges is read as text (object / str) although it is a money value. Checking it showed that some rows "
              "contain a blank string instead of a number, so it is converted to numeric in the cleaning step.")

    doc.add_heading("4.2 Summary statistics", 2)
    table(doc, ["Column", "count", "mean", "std", "min", "25%", "50%", "75%", "max", "skew"],
          [[r["column"], r["count"], r["mean"], r["std"], r["min"], r["25%"], r["50%"], r["75%"], r["max"], r["skew"]]
           for r in pre["numeric_summary"]], font=8.5)
    table(doc, ["Categorical column", "count", "unique", "most frequent", "freq"],
          [[r["column"], r["count"], r["unique"], r["top"], r["freq"]] for r in pre["categorical_summary"]], font=8.5,
          widths=[1.8, 0.8, 0.8, 2.0, 0.8])
    num = {r["column"]: r for r in pre["numeric_summary"]}
    para(doc, f"Average tenure is {num['tenure']['mean']:.1f} months and average monthly charge is "
              f"{num['MonthlyCharges']['mean']:.2f}. TotalCharges is right skewed (skew {num['TotalCharges']['skew']:.2f}) "
              f"and has a much bigger range than the other numeric columns, which is why normalization is needed. "
              f"Only {round(num['SeniorCitizen']['mean'] * 100, 1)}% of customers are senior citizens.")

    doc.add_heading("4.3 Missing values and imputation", 2)
    mb = pre["missing_values_before"]
    table(doc, ["Column", "Missing before", "Strategy", "Value used", "Missing after"],
          [[c, mb.get(c, 0), v["strategy"], v["value"], 0] for c, v in pre["imputation"].items()]
          or [["-", 0, "-", "-", 0]], widths=[1.6, 1.2, 1.2, 1.4, 1.2])
    para(doc, f"We check both NaN values and blank strings. {sum(mb.values())} values were missing, all in TotalCharges. "
              "These customers have tenure 0 (they have just joined), so nothing has been billed yet. We imputed the "
              "numeric columns with the median because TotalCharges is skewed and the median is not pulled by large "
              "values. Categorical columns would be filled with the mode (none were missing). After cleaning "
              f"{pre['missing_values_after']} missing values remain. Duplicate customer IDs found: {pre['duplicate_ids']}.")

    doc.add_heading("4.4 Normalization", 2)
    table(doc, ["Column", "Method", "min", "max", "mean", "std"],
          [[r["column"], r["method"], r["min"], r["max"], r["mean"], r["std"]] for r in pre["normalization"]], font=8.5)
    para(doc, "Two methods were applied to tenure, MonthlyCharges and TotalCharges: Min-Max scaling to the range 0-1 and "
              "Z-score standardisation (mean 0, std 1). The table shows the values before and after. The Z-score version is "
              "used as model input so that TotalCharges (up to ~8,700) does not dominate tenure (0-72). Outputs: "
              "output/normalized_data.csv and output/cleaned_data.csv.")
    screenshot(doc, "dash_prep", missing)

    # ---------------- 5. EDA ----------------
    doc.add_heading("5. Exploratory Data Analysis (1.4)", 1)
    doc.add_heading("5.1 Correlation between numeric features", 2)
    table(doc, ["Feature", "Pearson r with Churn", "Spearman with Churn", "Point-biserial r", "p-value"],
          [[r["feature"], f"{eda['pearson_with_churn'][r['feature']]:.3f}", f"{eda['spearman_with_churn'][r['feature']]:.3f}",
            f"{r['point_biserial_r']:.3f}", "< 0.001" if (r["p_value"] or 0) < 0.001 else f"{r['p_value']:.3f}"]
           for r in eda["numeric_vs_churn"]], widths=[1.5, 1.3, 1.3, 1.3, 1.0])
    pairs = ", ".join(f"{p['pair']} (r = {p['r']})" for p in eda["strong_numeric_pairs"]) or "none"
    para(doc, f"Tenure has the strongest (negative) correlation with churn, i.e. customers who stay longer are less likely "
              f"to leave. MonthlyCharges is positively correlated: higher bills mean more churn. Strongly correlated "
              f"numeric pairs (|r| >= 0.5): {pairs}. This is expected because TotalCharges is roughly tenure x "
              "MonthlyCharges, so the two carry overlapping information.")

    doc.add_heading("5.2 Association between categorical features and churn (Cramér's V)", 2)
    cv = eda["categorical_vs_churn"]
    table(doc, ["Feature", "Cramér's V", "Feature", "Cramér's V"],
          [[a["feature"], f"{a['cramers_v']:.3f}", b["feature"] if b else "", f"{b['cramers_v']:.3f}" if b else ""]
           for a, b in zip(cv[: (len(cv) + 1) // 2], cv[(len(cv) + 1) // 2:] + [None])], widths=[1.8, 1.1, 1.8, 1.1])
    para(doc, f"Pearson correlation cannot be used for text categories, so we used Cramér's V (based on the chi-square "
              f"test, 0 = no association, 1 = perfect). {cv[0]['feature']}, {cv[1]['feature']} and {cv[2]['feature']} are "
              f"the most associated with churn, while {cv[-1]['feature']} and {cv[-2]['feature']} have almost no association.")
    chart(doc, res, "correlation_heatmap.png", "Figure: Pearson correlation (left) and Cramér's V matrix (right)")

    doc.add_heading("5.3 Binning", 2)
    for key, title in (("tenure_group", "tenure (months) - fixed business bins"), ("charge_band", "MonthlyCharges - quartile bins")):
        para(doc, f"Binning of {title}:", None).runs[0].bold = True
        table(doc, ["Bin", "Customers", "Churn rate %"],
              [[b["bin"], b["customers"], b["churn_rate_%"]] for b in res["binning"][key]], widths=[1.6, 1.2, 1.2])
    tg = {b["bin"]: b["churn_rate_%"] for b in res["binning"]["tenure_group"]}
    para(doc, f"Binning makes the pattern easy to see: churn is {tg.get('0-12 m')}% in the first year but only "
              f"{tg.get('49-72 m')}% for customers with more than 4 years. The binned columns are also used as features.")

    doc.add_heading("5.4 Encoding", 2)
    enc = res["encoding"]
    table(doc, ["Type", "Columns", "Result"], [
        ["Label encoding", ", ".join(enc["label_encoded"]), "Yes/No -> 1/0, Female/Male -> 0/1"],
        ["One-hot encoding", ", ".join(enc["one_hot_columns"]), "one 0/1 column per category"],
        ["Total model features", "", str(enc["total_features"])],
    ], widths=[1.3, 3.6, 1.7])
    para(doc, "Binary columns are label encoded because they have only two values. Multi-class columns such as Contract or "
              "PaymentMethod are one-hot encoded, because label encoding them would create a false order "
              "(e.g. 'Two year' > 'One year'). The encoded data is saved as output/encoded_features.csv.")

    doc.add_heading("5.5 Feature importance", 2)
    fi = res["feature_importance"][:10]
    table(doc, ["Rank", "Feature", "RF importance", "Mutual information"],
          [[i + 1, r["feature"], f"{r['rf_importance']:.4f}", f"{r['mutual_info']:.4f}"] for i, r in enumerate(fi)],
          widths=[0.5, 3.0, 1.4, 1.4])
    para(doc, f"We trained a Random Forest (class_weight balanced, 80/20 stratified split) on the encoded data and took its "
              f"feature importances, and cross-checked with mutual information. The baseline model reaches accuracy "
              f"{mdl['accuracy']:.3f}, recall {mdl['recall']:.3f}, F1 {mdl['f1']:.3f} and ROC-AUC {mdl['roc_auc']:.3f}, "
              "so the features do carry real information about churn. Both methods agree that tenure, contract type, "
              "charges, internet service (fibre optic) and missing online security / tech support are the main drivers.")
    chart(doc, res, "feature_importance.png", "Figure: Random Forest importance and mutual information (top 15)")

    doc.add_heading("5.6 Visualisation - univariate analysis", 2)
    chart(doc, res, "churn_distribution.png", "Figure: churn distribution (class imbalance)")
    chart(doc, res, "numeric_distributions.png", "Figure: histograms with KDE of numeric columns")
    chart(doc, res, "numeric_boxplots.png", "Figure: box plots of numeric columns (no extreme outliers)")
    chart(doc, res, "categorical_counts.png", "Figure: customers by contract, internet service and payment method")
    para(doc, f"The target is imbalanced ({100 - ds['churn_rate_%']:.1f}% No vs {ds['churn_rate_%']}% Yes), so we used a "
              "stratified split and balanced class weights. Tenure is U-shaped (many new and many very loyal customers), "
              "TotalCharges is right skewed and the box plots show no extreme outliers. Month-to-month is the most common "
              "contract and electronic check the most common payment method.")

    doc.add_heading("5.7 Visualisation - bivariate analysis", 2)
    chart(doc, res, "charges_tenure_by_churn.png", "Figure: monthly charges and tenure split by churn")
    chart(doc, res, "churn_rate_by_category.png", "Figure: churn rate by contract, tenure group and charge band")
    chart(doc, res, "tenure_vs_totalcharges.png", "Figure: tenure vs total charges coloured by churn")
    chart(doc, res, "service_payment_vs_churn.png", "Figure: internet service and payment method vs churn (stacked %)")
    para(doc, "Churners have clearly higher monthly charges and much shorter tenure. Month-to-month customers churn far "
              "more than one or two year contracts. The scatter plot shows the churners concentrated at low tenure.")

    doc.add_heading("5.8 Key insights for the business", 2)
    for t in ["New customers (first 12 months) on month-to-month contracts are the highest risk group - offer them a "
              "discount to move to a 1 or 2 year contract.",
              "Fibre optic customers with high monthly charges churn more - check pricing / service quality for this segment.",
              "Customers without online security and tech support churn more - bundling these services may help retention.",
              "Electronic check payers churn more than auto-pay customers - promote automatic payment methods.",
              "Gender and phone service have almost no relation with churn and can be ignored for targeting."]:
        bullet(doc, t)
    screenshot(doc, "dash_eda", missing)

    # ---------------- 6. DataOps ----------------
    doc.add_heading("6. DataOps - Workflow, Schedule, Logging and Cloud Dashboard (1.5)", 1)
    doc.add_heading("6.1 Workflow design", 2)
    para(doc, "Every activity of 1.3 and 1.4 is written as a separate Prefect task and the tasks are chained in the flow "
              "telecom-customer-churn-analysis. Splitting into tasks means each step is tracked separately in Prefect "
              "(state, duration, logs) and a failure shows exactly which step failed.")
    table(doc, ["#", "Prefect task", "Activity"], [
        [1, "ingest-data", "read / download CSV, validate (2 retries)"],
        [2, "profile-data", "summary statistics, data types, missing values, duplicates"],
        [3, "clean-and-impute", "type fix, median / mode imputation"],
        [4, "normalize-data", "Min-Max and Z-score normalization"],
        [5, "bin-features", "tenure groups, monthly charge quartiles"],
        [6, "encode-features", "label + one-hot encoding"],
        [7, "correlation-analysis", "Pearson, Spearman, point-biserial, Cramér's V"],
        [8, "feature-importance", "Random Forest + mutual information"],
        [9, "visualize-data", "10 univariate / bivariate charts"],
        [10, "publish-results", "latest.json, run history, Prefect artifacts"],
    ], widths=[0.4, 1.8, 4.3])
    doc.add_heading("6.2 Scheduling every 2 minutes", 2)
    code(doc, 'telecom_churn_pipeline.serve(\n    name="telecom-churn-every-2-minutes",\n    interval=120,   # every 2 minutes\n'
              '    tags=["assignment-1", "dataops", "churn"],\n)')
    para(doc, "run_pipeline.py creates the deployment telecom-churn-every-2-minutes in Prefect Cloud with an interval "
              "schedule of 120 seconds and keeps a process running that picks up and executes each scheduled run.")
    doc.add_heading("6.3 Logging and monitoring", 2)
    for t in ["Each task logs what it did (row counts, data types, missing values, imputation value, normalization table, "
              "bins, correlations, top features, model metrics) using Prefect's run logger. These logs are sent to Prefect "
              "Cloud and shown under each flow run.",
              "The same log lines are also written to logs/pipeline.log on the machine running the flow.",
              "At the end of each run the publish-results task creates Prefect artifacts (a markdown run summary and two "
              "tables: summary statistics and feature importance) which are visible on the Prefect Cloud dashboard.",
              "run_history.json keeps the last 50 runs (duration, missing values, ROC-AUC); the Streamlit dashboard plots it.",
              "Prefect shows the state of every run (Scheduled, Running, Completed, Failed) and the duration of each task."]:
        bullet(doc, t)
    for k in ("prefect_deployment", "prefect_graph", "prefect_logs", "prefect_artifacts", "dash_mon"):
        screenshot(doc, k, missing)

    # ---------------- 7. API ----------------
    doc.add_heading("7. API Access (Sub-objective 2)", 1)
    doc.add_heading("7.1 Retrieving key application details using built-in APIs (3.1)", 2)
    para(doc, "Prefect has a built-in REST API (the same one its UI uses). Our FastAPI service calls it with the Prefect "
              "Cloud API key (Bearer token) and returns the useful parts in a simple form.")
    table(doc, ["Prefect built-in endpoint", "Used for"], [
        ["GET /admin/version", "Prefect server version"],
        ["POST /flows/filter", "flow name, id, creation time"],
        ["POST /deployments/filter", "deployment, schedule (interval), status, tags, entrypoint"],
        ["POST /flow_runs/filter", "latest run, next scheduled run, recent runs"],
        ["POST /flow_runs/count", "run statistics (finished, completed, failed)"],
        ["GET /flow_runs/{id}", "details of one run"],
        ["POST /task_runs/filter", "the 10 task runs (pipeline steps) of a run"],
        ["POST /logs/filter", "activity logs of a run"],
        ["POST /deployments/{id}/create_flow_run", "trigger a run on demand"],
    ], widths=[2.8, 3.8])
    table(doc, ["Our endpoint", "Method", "Status codes", "Returns"], [
        ["/api/v1/health", "GET", "200", "service status"],
        ["/api/v1/prefect/details", "GET", "200", "flow, deployment, schedule, latest/next run, statistics"],
        ["/api/v1/prefect/flows", "GET", "200", "flows"],
        ["/api/v1/prefect/deployments", "GET", "200", "deployments + schedule"],
        ["/api/v1/prefect/flow-runs?limit=", "GET", "200, 422", "recent runs"],
        ["/api/v1/prefect/flow-runs/{id}", "GET", "200, 404, 422", "run + task runs"],
        ["/api/v1/prefect/logs", "GET", "200", "run logs"],
        ["/api/v1/results[/{section}]", "GET", "200, 404", "pipeline output"],
        ["/api/v1/history", "GET", "200", "metrics of last runs"],
        ["/api/v1/pipeline/run", "POST", "202, 503", "start a run now"],
    ], widths=[2.3, 0.7, 1.1, 2.5])

    doc.add_heading("7.2 Application details displayed (3.2)", 2)
    det = next((r["response"] for r in api.get("results", []) if r["url"].endswith("/prefect/details")
                and isinstance(r["response"], dict)), None)
    if det and det.get("deployment"):
        d, lr, nr, st = det["deployment"], det.get("latest_flow_run") or {}, det.get("next_scheduled_run") or {}, det["run_statistics"]
        table(doc, ["#", "Application detail", "Value (from API)"], [
            [1, "Prefect version / mode", f"{det['prefect_version']} / {det['prefect_mode']}"],
            [2, "Flow name", det["flow"]["name"]],
            [3, "Deployment name", d["name"]],
            [4, "Schedule", d["schedule"]],
            [5, "Deployment status", f"{d['status']} (paused = {d['paused']})"],
            [6, "Deployment tags / entrypoint", f"{', '.join(d['tags'] or [])} / {d['entrypoint']}"],
            [7, "Latest flow run", f"{lr.get('name')} - {lr.get('state')} - {lr.get('duration_seconds')} s"],
            [8, "Next scheduled run", f"{nr.get('name')} at {nr.get('expected_start_time')}"],
            [9, "Run statistics", f"{st['completed']} completed / {st['failed']} failed / {st['finished_runs']} finished "
                                  f"({st['success_rate_%']}% success)"],
        ], widths=[0.4, 2.0, 4.2])
    para(doc, "These details are shown on the first tab of the Streamlit dashboard as metric cards, and the raw JSON "
              "response is available below them.")
    screenshot(doc, "dash_app", missing)

    doc.add_heading("7.3 API testing and documentation (3.3)", 2)
    para(doc, "We tested the APIs in three ways: (1) Postman collection postman/churn-api.postman_collection.json with a "
              "status code test on every request, (2) the Swagger UI generated by FastAPI at /docs, and (3) the script "
              "scripts/smoke_test.py which checks the status code of every endpoint and stores the request/response. "
              "Positive tests expect 200/202 and negative tests check that wrong input gives 404 or 422 instead of an error 500.")
    if api.get("results"):
        para(doc, f"Result of scripts/smoke_test.py ({api['run_at']}): {api['passed']} / {api['total']} passed.", None)
        table(doc, ["Test", "Request", "Expected", "Actual", "Time (ms)", "Result"],
              [[r["test"], f"{r['method']} {r['url'].split('://', 1)[1].split('/', 1)[1] if '/' in r['url'].split('://', 1)[1] else r['url']}",
                r["expected_status"], r["status_code"], r["elapsed_ms"], "PASS" if r["passed"] else "FAIL"]
               for r in api["results"]], widths=[1.6, 2.6, 0.6, 0.6, 0.6, 0.5], font=8)
        doc.add_heading("Sample requests and responses", 3)
        for name in ("Prefect application details", "Trigger pipeline run", "Unknown result section", "Invalid query parameter"):
            r = next((x for x in api["results"] if x["test"] == name), None)
            if r:
                para(doc, f"{r['method']} {r['url']}  ->  HTTP {r['status_code']}", f"{name}: ")
                body = r["response"] if isinstance(r["response"], str) else json.dumps(r["response"], indent=2)
                code(doc, body[:1400] + ("\n..." if len(body) > 1400 else ""))
    for k in ("swagger", "postman_ok", "postman_runner", "postman_neg", "postman_prefect"):
        screenshot(doc, k, missing)

    # ---------------- 8. conclusion ----------------
    doc.add_heading("8. Conclusion", 1)
    para(doc, "We built a working cloud based data pipeline for telecom churn. The Prefect flow ingests the Kaggle/IBM "
              "dataset, profiles and cleans it, normalizes, bins and encodes the features, runs correlation and feature "
              "importance analysis and produces 10 charts. It runs automatically every 2 minutes and every run, task and "
              "log line is visible on the Prefect Cloud dashboard. Through Prefect's built-in REST API and our FastAPI "
              "service we can read the flow, deployment, schedule, run and log details, and all endpoints were tested "
              "with Postman and a test script with the expected status codes.")
    para(doc, "The analysis shows that short tenure, month-to-month contracts, high monthly charges, fibre optic internet "
              "and missing support services are the main churn drivers. Possible next steps are adding a prediction "
              "endpoint, data drift checks between runs, and alerts (Prefect automations) when a run fails.")

    # ---------------- 9. contribution ----------------
    doc.add_heading("9. Contribution of Group Members", 1)
    table(doc, ["Name", "BITS ID", "Contribution", "Share"],
          [[m["name"], m["bits_id"], m["contribution"], m.get("share", "")] for m in members],
          widths=[1.4, 1.2, 3.4, 0.6])
    if cfg.get("video_link"):
        para(doc, cfg["video_link"], "Demo video (Google Drive): ")

    # ---------------- appendix ----------------
    doc.add_heading("Appendix - How to run the project", 1)
    code(doc, "pip install -r requirements.txt\nprefect cloud login\n"
              "python run_pipeline.py                         # scheduled flow, every 2 min\n"
              "uvicorn main:app --port 8000                   # API + Swagger (/docs)\n"
              "streamlit run dashboard.py                     # dashboard (:8501)\n"
              "python scripts/smoke_test.py                   # API tests\n"
              "python -m unittest discover -s tests -v        # unit tests")
    code(doc, "pipeline.py           Prefect flow and 10 tasks\nrun_pipeline.py       2-minute deployment\n"
              "main.py               FastAPI service (Prefect REST API)\ndashboard.py          Streamlit dashboard\n"
              "postman/              Postman collection\nscripts/smoke_test.py API test script\n"
              "tests/                unit tests\noutput/ logs/         results, charts and logs")

    out = BASE / f"{group_id}.docx"
    doc.save(out)
    print(f"Report saved: {out}")
    if det and det.get("prefect_mode") != "Prefect Cloud":
        print("\nWARNING: API evidence was collected against a LOCAL Prefect server. Connect to Prefect Cloud, "
              "run scripts/smoke_test.py again and regenerate, so the report matches the 'Prefect Cloud' text.")
    if missing:
        print(f"\n{len(missing)} screenshot(s) still missing - save them in evidence/ and run again:")
        for f, how in missing:
            print(f"  {f:32} <- {how}")


if __name__ == "__main__":
    build()
