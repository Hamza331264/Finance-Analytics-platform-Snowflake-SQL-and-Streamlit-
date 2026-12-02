import streamlit as st
import pandas as pd
import numpy as np
from snowflake.snowpark.context import get_active_session
from datetime import datetime

# =============================================================================
# INDUSTRIAL FINANCE INTELLIGENCE | EXECUTIVE DECISION PLATFORM
# Snowflake Native Streamlit | OPAR - SUVAD - RODIP
# =============================================================================

st.set_page_config(
    page_title="Industrial Finance Intelligence",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ------------------------------- DESIGN SYSTEM -------------------------------
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700;800&display=swap');
:root { --navy:#102238; --navy2:#183a55; --teal:#13b8a6; --ink:#17283d; --muted:#718096; --line:#e5ebf2; }
html, body, [class*="css"] { font-family:'DM Sans',sans-serif; }
.stApp { background:#f3f6fa; color:var(--ink); }
.block-container { max-width:1600px; padding-top:1.35rem; padding-bottom:2rem; }
[data-testid="stSidebar"] { background:linear-gradient(180deg,#102238 0%,#183a55 100%); }
[data-testid="stSidebar"] * { color:#f5f8fc; }
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p { color:#d5e0eb; }
[data-testid="stMetric"] { background:#fff; border:1px solid var(--line); border-radius:15px; padding:17px 18px; box-shadow:0 5px 18px rgba(16,34,56,.045); }
[data-testid="stMetricLabel"] { color:#73849a; font-weight:600; }
[data-testid="stMetricValue"] { color:#14283f; font-weight:800; font-size:1.55rem; }
[data-testid="stMetricDelta"] { font-weight:600; }
.ifi-hero { background:linear-gradient(112deg,#102238 0%,#173c59 62%,#087e7a 100%); padding:30px 34px; border-radius:20px; color:white; margin-bottom:22px; box-shadow:0 12px 30px rgba(16,34,56,.13); }
.ifi-eyebrow { color:#54dfcf; font-size:11px; font-weight:800; letter-spacing:2px; text-transform:uppercase; }
.ifi-title { font-size:30px; line-height:1.2; font-weight:800; margin-top:9px; }
.ifi-subtitle { color:#c2d2e0; font-size:14px; margin-top:8px; }
.ifi-section { color:#0b9d91; font-size:11px; font-weight:800; letter-spacing:1.8px; text-transform:uppercase; margin:8px 0 3px; }
.ifi-note { color:#75849a; font-size:12px; }
.ifi-panel { background:#fff; border:1px solid var(--line); border-radius:15px; padding:18px 20px; margin-bottom:12px; }
div[data-testid="stTabs"] button { font-weight:650; }
.stButton button, .stDownloadButton button { border-radius:9px; font-weight:650; }
hr { border-color:#e5ebf2; }
</style>
""", unsafe_allow_html=True)

# ------------------------------- CONSTANTS -----------------------------------
DB_SCHEMA = "FINANCE_ANALYTICS.MART"
VIEW_NAMES = {
    "finance": "V_FINANCIAL_CONTROL",
    "costs": "V_COST_DRIVER_DETAIL",
    "operations": "V_OPERATIONAL_EFFICIENCY",
    "alerts": "V_MANAGEMENT_ALERTS",
}
REQUIRED_FINANCE = ["YEAR", "SITE_NAME", "MONTH_NUMBER", "REVENUE_MAD", "ACTUAL_COST_MAD"]

# -------------------------------- UTILITIES -----------------------------------
def money(value, decimals=0):
    if value is None or pd.isna(value):
        return "—"
    return f"{value:,.{decimals}f} MAD".replace(",", " ")

def number(value, decimals=0):
    if value is None or pd.isna(value):
        return "—"
    return f"{value:,.{decimals}f}".replace(",", " ")

def pct(value, decimals=1):
    if value is None or pd.isna(value):
        return "—"
    return f"{value * 100:.{decimals}f} %"

def safe_div(a, b):
    try:
        if b is None or pd.isna(b) or float(b) == 0:
            return np.nan
        return float(a) / float(b)
    except (TypeError, ValueError):
        return np.nan

def numeric_sum(df, col):
    if df is None or df.empty or col not in df.columns:
        return 0.0
    return pd.to_numeric(df[col], errors="coerce").fillna(0).sum()

def has_cols(df, cols):
    return all(c in df.columns for c in cols)

def filter_frame(df, years, sites, months):
    if df is None or df.empty:
        return pd.DataFrame() if df is None else df.copy()
    out = df.copy()
    if "YEAR" in out.columns and years:
        out = out[pd.to_numeric(out["YEAR"], errors="coerce").isin(years)]
    if "SITE_NAME" in out.columns and sites:
        out = out[out["SITE_NAME"].astype(str).isin([str(x) for x in sites])]
    if "MONTH_NUMBER" in out.columns and months:
        out = out[pd.to_numeric(out["MONTH_NUMBER"], errors="coerce").isin(months)]
    return out.copy()

def show_empty(message):
    st.info(message)

def section(title, caption=None):
    st.markdown(f'<div class="ifi-section">{title}</div>', unsafe_allow_html=True)
    if caption:
        st.caption(caption)

def safe_group_sum(df, group_col, value_col, label=None):
    if df.empty or not has_cols(df, [group_col, value_col]):
        return pd.DataFrame(columns=[group_col, value_col])
    x = df[[group_col, value_col]].copy()
    x[value_col] = pd.to_numeric(x[value_col], errors="coerce").fillna(0)
    return x.groupby(group_col, dropna=False, as_index=False)[value_col].sum().sort_values(value_col, ascending=False)

def download_csv(df, filename, label="Exporter CSV"):
    if df is None or df.empty:
        st.caption("Aucune donnée à exporter pour cette sélection.")
        return
    st.download_button(label, df.to_csv(index=False).encode("utf-8-sig"), filename, "text/csv", use_container_width=False)

# ------------------------------ SNOWFLAKE ------------------------------------
@st.cache_resource
def get_data_source():
    """Use the active Snowflake session in Snowsight, or local secrets for development."""
    try:
        active_session = get_active_session()
        return {"mode": "snowpark", "connection": active_session}
    except Exception:
        if "snowflake" not in st.secrets:
            raise RuntimeError(
                "Aucune session Snowflake active. Dans Snowsight, lance l'application "
                "depuis Streamlit. En local, configure .streamlit/secrets.toml à partir "
                "de secrets.toml.example."
            )
        import snowflake.connector
        cfg = dict(st.secrets["snowflake"])
        required = ["account", "user", "password", "warehouse", "database", "schema"]
        missing = [key for key in required if not cfg.get(key)]
        if missing:
            raise RuntimeError("Paramètres Snowflake manquants dans secrets.toml : " + ", ".join(missing))
        connection = snowflake.connector.connect(
            account=cfg["account"],
            user=cfg["user"],
            password=cfg["password"],
            warehouse=cfg["warehouse"],
            database=cfg["database"],
            schema=cfg["schema"],
            role=cfg.get("role") or None,
        )
        return {"mode": "connector", "connection": connection}

@st.cache_data(ttl=300, show_spinner="Chargement des données Snowflake...")
def load_view(view_name):
    if view_name not in VIEW_NAMES.values():
        raise ValueError("Vue non autorisée.")
    source = get_data_source()
    query = f"SELECT * FROM {DB_SCHEMA}.{view_name}"
    if source["mode"] == "snowpark":
        return source["connection"].sql(query).to_pandas()
    return pd.read_sql(query, source["connection"])

@st.cache_data(ttl=300, show_spinner="Préparation des jeux de données...")
def load_all():
    return {k: load_view(v) for k, v in VIEW_NAMES.items()}

# --------------------------------- HEADER -------------------------------------
st.markdown("""
<div class="ifi-hero">
  <div class="ifi-eyebrow">SBU Manufacturing · Finance · Operations · Performance</div>
  <div class="ifi-title">INDUSTRIAL FINANCE INTELLIGENCE</div>
  <div class="ifi-subtitle">Executive Decision Platform &nbsp; | &nbsp; OPAR · SUVAD · RODIP</div>
</div>
""", unsafe_allow_html=True)

# -------------------------------- DATA LOAD -----------------------------------
try:
    raw = load_all()
    finance_raw, costs_raw = raw["finance"], raw["costs"]
    operations_raw, alerts_raw = raw["operations"], raw["alerts"]
except Exception as exc:
    st.error("Impossible de charger les vues Snowflake. Vérifie les privilèges du rôle et les noms des vues.")
    st.exception(exc)
    st.stop()

if finance_raw.empty:
    st.warning("La vue V_FINANCIAL_CONTROL ne contient aucune donnée.")
    st.stop()
missing_required = [c for c in REQUIRED_FINANCE if c not in finance_raw.columns]
if missing_required:
    st.error(f"Colonnes obligatoires absentes de V_FINANCIAL_CONTROL : {', '.join(missing_required)}")
    st.stop()

# ------------------------------ GLOBAL FILTERS -------------------------------
st.sidebar.markdown("# INDUSTRIAL FI")
st.sidebar.caption("EXECUTIVE ANALYTICS WORKSPACE")
st.sidebar.divider()

year_values = sorted(pd.to_numeric(finance_raw["YEAR"], errors="coerce").dropna().astype(int).unique().tolist())
site_values = sorted(finance_raw["SITE_NAME"].dropna().astype(str).unique().tolist())
month_values = sorted(pd.to_numeric(finance_raw["MONTH_NUMBER"], errors="coerce").dropna().astype(int).unique().tolist())
month_labels = {i: f"{i:02d} · {pd.Timestamp(2000, i, 1).strftime('%B')}" for i in range(1, 13)}

with st.sidebar:
    st.markdown("### Analysis scope")
    selected_years = st.multiselect("Fiscal year", year_values, default=year_values, key="global_years")
    selected_sites = st.multiselect("Industrial site", site_values, default=site_values, key="global_sites")
    selected_months = st.multiselect("Months", month_values, default=month_values, format_func=lambda x: month_labels.get(x, str(x)), key="global_months")
    st.caption("Les filtres sont synchronisés sur tous les modules lorsque les colonnes correspondantes existent.")
    st.divider()
    st.markdown("### Workspace")
    page = st.radio("Navigation", [
        "Executive Cockpit", "Site Benchmarking", "Cost Intelligence",
        "Operational Intelligence", "Variance & Root Cause", "Risk & Alerts Center",
        "Decision Simulator", "Data Governance"
    ], label_visibility="collapsed")
    st.divider()
    if st.button("↻ Refresh Snowflake data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()
    st.caption("Source: Snowflake · MART layer")
    st.caption("Cache: 5 minutes")

if not selected_years or not selected_sites or not selected_months:
    st.warning("Sélectionne au moins une année, un site et un mois dans le panneau latéral.")
    st.stop()

finance = filter_frame(finance_raw, selected_years, selected_sites, selected_months)
costs = filter_frame(costs_raw, selected_years, selected_sites, selected_months)
operations = filter_frame(operations_raw, selected_years, selected_sites, selected_months)
alerts = filter_frame(alerts_raw, selected_years, selected_sites, selected_months)

# ------------------------------- KPI ENGINE ----------------------------------
revenue = numeric_sum(finance, "REVENUE_MAD")
actual_cost = numeric_sum(finance, "ACTUAL_COST_MAD")
budget_cost = numeric_sum(finance, "BUDGET_COST_MAD")
production = numeric_sum(finance, "PRODUCTION_TONS")
budget_production = numeric_sum(finance, "BUDGET_PRODUCTION_TONS")
gross_margin = revenue - actual_cost
margin_rate = safe_div(gross_margin, revenue)
cost_variance = actual_cost - budget_cost
cost_variance_rate = safe_div(cost_variance, budget_cost)
production_achievement = safe_div(production, budget_production)
cost_per_ton = safe_div(actual_cost, production)

# ============================== 1. EXECUTIVE ================================
if page == "Executive Cockpit":
    section("Management analytics", "Vue consolidée de la performance financière et industrielle sur le périmètre sélectionné.")
    st.header("Executive Cockpit")
    k = st.columns(4)
    k[0].metric("Revenue", money(revenue))
    k[1].metric("Actual costs", money(actual_cost))
    k[2].metric("Gross margin", money(gross_margin), delta=pct(margin_rate) if not pd.isna(margin_rate) else None)
    k[3].metric("Cost variance vs budget", money(cost_variance), delta=pct(cost_variance_rate) if not pd.isna(cost_variance_rate) else None, delta_color="inverse")
    k2 = st.columns(4)
    k2[0].metric("Gross margin %", pct(margin_rate))
    k2[1].metric("Production", f"{number(production)} tons")
    k2[2].metric("Production achievement", pct(production_achievement))
    k2[3].metric("Cost per ton", money(cost_per_ton))

    st.divider()
    left, right = st.columns([1.25, 1])
    with left:
        section("Financial trajectory", "Monthly evolution based on the selected period.")
        if has_cols(finance, ["YEAR", "MONTH_NUMBER", "REVENUE_MAD", "ACTUAL_COST_MAD", "BUDGET_COST_MAD"]):
            trend = finance.groupby(["YEAR", "MONTH_NUMBER"], as_index=False).agg({"REVENUE_MAD":"sum", "ACTUAL_COST_MAD":"sum", "BUDGET_COST_MAD":"sum"})
            trend["Period"] = trend["YEAR"].astype(int).astype(str) + "-" + trend["MONTH_NUMBER"].astype(int).astype(str).str.zfill(2)
            trend = trend.sort_values(["YEAR", "MONTH_NUMBER"]).set_index("Period")
            st.line_chart(trend[["REVENUE_MAD", "ACTUAL_COST_MAD", "BUDGET_COST_MAD"]], use_container_width=True)
        else:
            show_empty("Colonnes de tendance mensuelle indisponibles.")
    with right:
        section("Executive signals", "Règles de lecture calculées à partir des données sélectionnées.")
        if budget_cost > 0 and cost_variance > 0:
            st.error(f"Cost overrun: {money(cost_variance)} ({pct(cost_variance_rate)} du budget).")
        elif budget_cost > 0:
            st.success("Les coûts sont au niveau ou en dessous du budget.")
        else:
            st.info("Budget de coûts indisponible : comparaison non calculée.")
        if not pd.isna(margin_rate) and margin_rate < 0:
            st.error("Marge brute négative : analyse prioritaire requise.")
        elif not pd.isna(margin_rate):
            st.success(f"Marge brute positive : {pct(margin_rate)} du chiffre d'affaires.")
        if not pd.isna(production_achievement) and production_achievement < 1:
            st.warning(f"Production sous budget : achievement de {pct(production_achievement)}.")
        elif not pd.isna(production_achievement):
            st.success("Objectif de production atteint ou dépassé.")
        if not alerts.empty and "SEVERITY" in alerts.columns:
            n_high = int((alerts["SEVERITY"].astype(str).str.upper() == "HIGH").sum())
            if n_high:
                st.warning(f"{n_high} alerte(s) HIGH dans le périmètre.")

    st.divider()
    section("Site contribution", "Comparaison des agrégats financiers par site.")
    if has_cols(finance, ["SITE_NAME", "REVENUE_MAD", "ACTUAL_COST_MAD"]):
        by_site = finance.groupby("SITE_NAME", as_index=False).agg({c:"sum" for c in ["REVENUE_MAD", "ACTUAL_COST_MAD", "BUDGET_COST_MAD", "PRODUCTION_TONS"] if c in finance.columns})
        by_site["GROSS_MARGIN_MAD"] = by_site["REVENUE_MAD"] - by_site["ACTUAL_COST_MAD"]
        st.dataframe(by_site, use_container_width=True, hide_index=True)
    else:
        show_empty("Données de comparaison par site indisponibles.")

# ============================== 2. SITE BENCH ================================
elif page == "Site Benchmarking":
    section("Performance comparison", "Identifier les écarts de performance entre les sites industriels.")
    st.header("Site Benchmarking")
    if not has_cols(finance, ["SITE_NAME", "REVENUE_MAD", "ACTUAL_COST_MAD"]):
        show_empty("Colonnes financières requises indisponibles.")
    else:
        agg = {c:"sum" for c in ["REVENUE_MAD", "ACTUAL_COST_MAD", "BUDGET_COST_MAD", "PRODUCTION_TONS", "BUDGET_PRODUCTION_TONS"] if c in finance.columns}
        s = finance.groupby("SITE_NAME", as_index=False).agg(agg)
        s["GROSS_MARGIN_MAD"] = s["REVENUE_MAD"] - s["ACTUAL_COST_MAD"]
        if "BUDGET_COST_MAD" in s:
            s["COST_VARIANCE_MAD"] = s["ACTUAL_COST_MAD"] - s["BUDGET_COST_MAD"]
        if "PRODUCTION_TONS" in s.columns:
            s["COST_PER_TON_MAD"] = s.apply(lambda r: safe_div(r["ACTUAL_COST_MAD"], r["PRODUCTION_TONS"]), axis=1)
        a, b = st.columns(2)
        with a:
            section("Gross margin by site")
            st.bar_chart(s.set_index("SITE_NAME")[["GROSS_MARGIN_MAD"]])
        with b:
            section("Actual vs budget costs")
            cols = [c for c in ["ACTUAL_COST_MAD", "BUDGET_COST_MAD"] if c in s.columns]
            st.bar_chart(s.set_index("SITE_NAME")[cols])
        st.dataframe(s, use_container_width=True, hide_index=True)
        download_csv(s, "site_benchmarking.csv", "Download site benchmarking")

# ============================== 3. COSTS =====================================
elif page == "Cost Intelligence":
    section("Cost structure & drivers", "Comprendre la composition de la base de coûts et prioriser les leviers d'analyse.")
    st.header("Cost Intelligence")
    if costs.empty:
        show_empty("Aucune donnée de coûts pour les filtres sélectionnés.")
    elif not has_cols(costs, ["ACTUAL_COST_MAD"]):
        show_empty("La colonne ACTUAL_COST_MAD est absente de la vue de coûts.")
    else:
        total_cost = numeric_sum(costs, "ACTUAL_COST_MAD")
        st.metric("Total cost base", money(total_cost))
        if "COST_CATEGORY" in costs.columns:
            cat = safe_group_sum(costs, "COST_CATEGORY", "ACTUAL_COST_MAD")
            cat["COST_SHARE_PCT"] = cat["ACTUAL_COST_MAD"].apply(lambda x: safe_div(x, total_cost) * 100 if total_cost else 0)
            left, right = st.columns([1.1, 1])
            with left:
                section("Cost composition")
                st.bar_chart(cat.set_index("COST_CATEGORY")[["ACTUAL_COST_MAD"]])
            with right:
                section("Cost share")
                st.dataframe(cat, use_container_width=True, hide_index=True)
        if "COSTCENTER_NAME" in costs.columns:
            st.divider()
            section("Largest cost centers", "Top 15 cost centers by actual cost.")
            centers = safe_group_sum(costs, "COSTCENTER_NAME", "ACTUAL_COST_MAD").head(15)
            st.bar_chart(centers.set_index("COSTCENTER_NAME")[["ACTUAL_COST_MAD"]])
            st.dataframe(centers, use_container_width=True, hide_index=True)
        if "SITE_NAME" in costs.columns:
            st.divider()
            section("Cost by site")
            site_cost = safe_group_sum(costs, "SITE_NAME", "ACTUAL_COST_MAD")
            st.bar_chart(site_cost.set_index("SITE_NAME")[["ACTUAL_COST_MAD"]])
        st.caption("Note : aucun écart budget par catégorie n'est affiché si la vue ne fournit pas de budget au même niveau de granularité.")
        download_csv(costs, "cost_driver_detail.csv", "Export cost details")

# ============================== 4. OPERATIONS ================================
elif page == "Operational Intelligence":
    section("Industrial performance", "Suivre la production et les intensités physiques par tonne produite.")
    st.header("Operational Intelligence")
    if operations.empty:
        show_empty("Aucune donnée opérationnelle pour les filtres sélectionnés.")
    else:
        op_prod = numeric_sum(operations, "PRODUCTION_TONS")
        energy = numeric_sum(operations, "ENERGY_MWH")
        raw_material = numeric_sum(operations, "RAW_MATERIAL_TONS")
        labor = numeric_sum(operations, "LABOR_HOURS")
        a, b, c, d = st.columns(4)
        a.metric("Production", f"{number(op_prod)} tons")
        b.metric("Energy", f"{number(energy)} MWh")
        c.metric("Raw materials", f"{number(raw_material)} tons")
        d.metric("Labor", f"{number(labor)} hours")
        x, y, z = st.columns(3)
        x.metric("Energy intensity", f"{number(safe_div(energy, op_prod), 4)} MWh/ton" if op_prod else "—")
        y.metric("Material intensity", f"{number(safe_div(raw_material, op_prod), 4)} ton/ton" if op_prod else "—")
        z.metric("Labor intensity", f"{number(safe_div(labor, op_prod), 4)} h/ton" if op_prod else "—")
        if has_cols(operations, ["SITE_NAME", "PRODUCTION_TONS"]):
            st.divider()
            section("Production by site")
            fields = [c for c in ["PRODUCTION_TONS", "BUDGET_PRODUCTION_TONS"] if c in operations.columns]
            prod_site = operations.groupby("SITE_NAME", as_index=False)[fields].sum()
            st.bar_chart(prod_site.set_index("SITE_NAME")[fields])
            st.dataframe(prod_site, use_container_width=True, hide_index=True)
        download_csv(operations, "operational_efficiency.csv", "Export operational data")

# ============================== 5. VARIANCE ==================================
elif page == "Variance & Root Cause":
    section("Financial control", "Quantifier les écarts globaux et isoler les principaux contributeurs disponibles dans les données.")
    st.header("Variance & Root Cause")
    if "BUDGET_COST_MAD" not in finance.columns:
        show_empty("La vue financière ne fournit pas BUDGET_COST_MAD : analyse d'écart impossible.")
    else:
        a, b, c = st.columns(3)
        a.metric("Actual costs", money(actual_cost))
        b.metric("Budget costs", money(budget_cost))
        c.metric("Variance", money(cost_variance), delta=pct(cost_variance_rate) if not pd.isna(cost_variance_rate) else None, delta_color="inverse")
        if has_cols(finance, ["SITE_NAME", "ACTUAL_COST_MAD", "BUDGET_COST_MAD"]):
            by_site = finance.groupby("SITE_NAME", as_index=False).agg({"ACTUAL_COST_MAD":"sum", "BUDGET_COST_MAD":"sum"})
            by_site["VARIANCE_MAD"] = by_site["ACTUAL_COST_MAD"] - by_site["BUDGET_COST_MAD"]
            by_site["VARIANCE_PCT"] = by_site.apply(lambda r: safe_div(r["VARIANCE_MAD"], r["BUDGET_COST_MAD"]), axis=1)
            st.subheader("Variance contribution by site")
            st.bar_chart(by_site.set_index("SITE_NAME")[["VARIANCE_MAD"]])
            st.dataframe(by_site, use_container_width=True, hide_index=True)
        if has_cols(finance, ["YEAR", "MONTH_NUMBER", "ACTUAL_COST_MAD", "BUDGET_COST_MAD"]):
            monthly = finance.groupby(["YEAR", "MONTH_NUMBER"], as_index=False).agg({"ACTUAL_COST_MAD":"sum", "BUDGET_COST_MAD":"sum"})
            monthly["VARIANCE_MAD"] = monthly["ACTUAL_COST_MAD"] - monthly["BUDGET_COST_MAD"]
            monthly["PERIOD"] = monthly["YEAR"].astype(int).astype(str) + "-" + monthly["MONTH_NUMBER"].astype(int).astype(str).str.zfill(2)
            st.subheader("Monthly variance trend")
            st.line_chart(monthly.sort_values(["YEAR", "MONTH_NUMBER"]).set_index("PERIOD")[["VARIANCE_MAD"]])
        st.info("La décomposition causale détaillée (prix, volume, mix, rendement) nécessite des données budgétaires et opérationnelles à granularité comparable. Cette page ne prétend pas attribuer une cause non présente dans les vues.")

# ============================== 6. ALERTS ====================================
elif page == "Risk & Alerts Center":
    section("Management control tower", "Registre des alertes exposées par la vue métier Snowflake.")
    st.header("Risk & Alerts Center")
    if alerts.empty:
        st.success("Aucune alerte dans le périmètre sélectionné.")
    else:
        severity = alerts["SEVERITY"].astype(str).str.upper() if "SEVERITY" in alerts.columns else pd.Series(["UNSPECIFIED"] * len(alerts), index=alerts.index)
        high = int((severity == "HIGH").sum())
        medium = int((severity == "MEDIUM").sum())
        low = int((severity == "LOW").sum())
        a, b, c, d = st.columns(4)
        a.metric("Total alerts", len(alerts))
        b.metric("High", high)
        c.metric("Medium", medium)
        d.metric("Low", low)
        if "ALERT_TYPE" in alerts.columns:
            st.subheader("Alerts by type")
            st.bar_chart(alerts.groupby("ALERT_TYPE").size().sort_values(ascending=False))
        st.subheader("Alert register")
        preferred = ["YEAR", "MONTH_NUMBER", "SITE_NAME", "ALERT_TYPE", "SEVERITY", "FINANCIAL_IMPACT_MAD", "DEVIATION_PCT", "ALERT_DESCRIPTION"]
        cols = [c for c in preferred if c in alerts.columns]
        st.dataframe(alerts[cols] if cols else alerts, use_container_width=True, hide_index=True)
        if high:
            st.error(f"Attention : {high} alerte(s) de criticité HIGH.")
        download_csv(alerts, "management_alerts.csv", "Export alert register")
        st.caption("Les seuils et règles de déclenchement doivent être validés par Finance et Operations avant usage décisionnel officiel.")

# ============================== 7. SIMULATOR ================================
elif page == "Decision Simulator":
    section("What-if analysis", "Tester des hypothèses de réduction de coûts et mesurer leur impact financier théorique.")
    st.header("Decision Simulator")
    if costs.empty or not has_cols(costs, ["COST_CATEGORY", "ACTUAL_COST_MAD"]):
        show_empty("La simulation nécessite COST_CATEGORY et ACTUAL_COST_MAD dans la vue de coûts.")
    else:
        scenario_name = st.text_input("Scenario name", "Manufacturing cost optimization")
        category_totals = costs.groupby("COST_CATEGORY")["ACTUAL_COST_MAD"].sum().fillna(0).to_dict()
        st.markdown("#### Reduction assumptions")
        rates = {}
        categories = list(category_totals.keys())
        for start in range(0, len(categories), 2):
            cols = st.columns(2)
            for j, category in enumerate(categories[start:start+2]):
                with cols[j]:
                    rates[category] = st.slider(f"{category} · reduction (%)", 0, 30, 5, key=f"scenario_{category}")
        rows = []
        for category, base in category_totals.items():
            rate = rates.get(category, 0)
            rows.append({"COST_CATEGORY":category, "CURRENT_COST_MAD":float(base), "REDUCTION_PCT":rate, "POTENTIAL_SAVINGS_MAD":float(base)*rate/100, "SCENARIO_COST_MAD":float(base)*(1-rate/100)})
        sim = pd.DataFrame(rows)
        total_base = sim["CURRENT_COST_MAD"].sum()
        savings = sim["POTENTIAL_SAVINGS_MAD"].sum()
        residual = total_base - savings
        st.divider()
        a, b, c, d = st.columns(4)
        a.metric("Baseline cost", money(total_base))
        b.metric("Potential savings", money(savings))
        c.metric("Residual cost", money(residual))
        d.metric("Overall reduction", pct(safe_div(savings, total_base)))
        st.subheader("Scenario impact by category")
        st.bar_chart(sim.set_index("COST_CATEGORY")[["CURRENT_COST_MAD", "SCENARIO_COST_MAD"]])
        st.dataframe(sim, use_container_width=True, hide_index=True)
        sim.insert(0, "SCENARIO_NAME", scenario_name)
        download_csv(sim, "industrial_cost_scenario.csv", "Download scenario results")
        st.warning("Simulation indicative uniquement : économies potentielles, non réalisées et non approuvées. Elle ne tient pas compte des coûts de mise en œuvre, contraintes techniques ou effets de volume.")

# ============================== 8. GOVERNANCE ================================
elif page == "Data Governance":
    section("Data quality & transparency", "Contrôler la fraîcheur, la complétude et la structure des jeux de données affichés.")
    st.header("Data Governance")
    datasets = {"Financial Control":finance, "Cost Driver Detail":costs, "Operational Efficiency":operations, "Management Alerts":alerts}
    selected_name = st.selectbox("Business dataset", list(datasets.keys()))
    df = datasets[selected_name]
    a, b, c, d = st.columns(4)
    a.metric("Rows", number(len(df)))
    b.metric("Columns", number(len(df.columns)))
    c.metric("Duplicate rows", number(int(df.duplicated().sum())))
    d.metric("Missing cells", number(int(df.isna().sum().sum())))
    if not df.empty:
        quality = pd.DataFrame({"COLUMN":df.columns, "DATA TYPE":[str(t) for t in df.dtypes], "MISSING VALUES":[int(df[c].isna().sum()) for c in df.columns], "MISSING %":[round(float(df[c].isna().mean()*100), 2) for c in df.columns]})
        st.subheader("Column quality profile")
        st.dataframe(quality, use_container_width=True, hide_index=True)
        st.subheader("Data preview")
        st.dataframe(df.head(500), use_container_width=True, hide_index=True)
        download_csv(df, f"{selected_name.lower().replace(' ','_')}.csv", "Download selected dataset")
    st.divider()
    st.subheader("Technical information")
    st.write({"Database / schema":DB_SCHEMA, "Financial view":VIEW_NAMES["finance"], "Cost view":VIEW_NAMES["costs"], "Operations view":VIEW_NAMES["operations"], "Alerts view":VIEW_NAMES["alerts"], "Data cache TTL":"300 seconds", "Generated at":datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
    st.caption("Les contrôles affichés sont des contrôles de profilage. Ils ne remplacent pas des tests automatisés de réconciliation comptable, de validité métier ou de lineage.")

# --------------------------------- FOOTER -------------------------------------
st.divider()
left, right = st.columns([3, 1])
with left:
    st.caption("INDUSTRIAL FINANCE INTELLIGENCE · Snowflake + Snowpark + Streamlit · Portfolio decision-support application")
with right:
    st.caption(f"Last rendered: {datetime.now().strftime('%H:%M:%S')}")
