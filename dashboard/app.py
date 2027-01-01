"""Energy dashboard. All business data comes from the local read-only API."""
from datetime import datetime, time, timedelta, timezone
from time import monotonic
import os
from zoneinfo import ZoneInfo

import pandas as pd
import plotly.express as px
import requests
import streamlit as st

st.set_page_config(page_title="GB Energy Demand", page_icon="⚡", layout="wide")
API = os.getenv("ENERGY_API_URL", "http://127.0.0.1:18081").rstrip("/")
LONDON = ZoneInfo("Europe/London")


@st.cache_data(ttl=30, show_spinner=False)
def get(path, params=None):
    response = requests.get(API + path, params=params, timeout=8)
    response.raise_for_status()
    return response.json()


def display_time(value):
    if not value:
        return "—"
    return pd.Timestamp(value).tz_convert(LONDON).strftime("%d %b %Y %H:%M %Z")


def fmt(value, suffix=""):
    return f"{value:,.1f}{suffix}" if value is not None else "—"


st.title("Great Britain electricity demand")
st.caption("Elexon ATL / B0610 · Real observations · Times shown in Europe/London unless stated")

auto_refresh = st.sidebar.toggle("Auto refresh every 30 seconds", value=True)
st.sidebar.caption(f"Last dashboard refresh: {datetime.now(timezone.utc):%d %b %Y %H:%M:%S} UTC")
st.session_state["_last_app_refresh"] = monotonic()


@st.fragment(run_every=30 if auto_refresh else None)
def refresh_tick():
    if monotonic() - st.session_state["_last_app_refresh"] >= 25:
        st.rerun()


refresh_tick()

try:
    latest_response = get("/api/v1/demand/latest")
except (requests.RequestException, ValueError):
    st.error("The data service is unavailable. Start the API and PostgreSQL, then refresh this page.")
    st.stop()

latest = latest_response.get("data")
if latest is None:
    st.info("No observations are available yet. Load a verified Silver snapshot into the warehouse.")
    st.stop()

latest_local = pd.Timestamp(latest["event_time_utc"]).tz_convert(LONDON)
with st.sidebar:
    st.header("Filters")
    start_date = st.date_input("From", value=(latest_local - pd.Timedelta(days=6)).date())
    end_date = st.date_input("Through", value=latest_local.date())
    if st.button("Refresh data"):
        st.cache_data.clear()
        st.rerun()
    st.caption("Dates are London calendar days. The displayed source is Elexon ATL.")
    st.link_button("Operational alerts · Grafana", "http://127.0.0.1:13000/alerting/list")

if start_date > end_date or (end_date - start_date).days >= 366:
    st.warning("Choose an ordered date range of at most 366 days.")
    st.stop()
start = datetime.combine(start_date, time.min, LONDON).astimezone(timezone.utc)
end = datetime.combine(end_date + timedelta(days=1), time.min, LONDON).astimezone(timezone.utc)
params = {"start": start.isoformat(), "end": end.isoformat()}

try:
    history = get("/api/v1/demand/history", {**params, "limit": 20000})
    kpis = get("/api/v1/kpis", params)
    pipeline_data = get("/api/v1/pipelines/status")
    quality_data = get("/api/v1/quality")
    forecasts = get("/api/v1/forecasts/latest", {"horizon": 48})
    evaluation = get("/api/v1/forecasts/evaluation")
except (requests.RequestException, ValueError):
    st.error("Some data could not be loaded. Check the API and warehouse, then refresh.")
    st.stop()

df = pd.DataFrame(history["data"])
if not df.empty:
    df["event_time_utc"] = pd.to_datetime(df["event_time_utc"], utc=True)
    df["local_time"] = df["event_time_utc"].dt.tz_convert(LONDON)
    df["local_date"] = df["local_time"].dt.date
    df["local_hour"] = df["local_time"].dt.strftime("%H:%M")
    df["weekday"] = df["local_time"].dt.day_name()

overview, forecasting, historical, cube_tab, catalog_tab, live, operations = st.tabs(["Overview", "Forecasting", "Historical Analytics", "Decision Cube", "Data Catalog", "Live Monitoring", "Pipeline & Data Quality"])

with overview:
    if latest_response.get("stale"):
        st.warning("Latest observation is stale. Its timestamp and source are shown below.")
    a, b, c, d = st.columns(4)
    a.metric("Latest observed", fmt(latest["demand_mw"], " MW"))
    b.metric("Period mean", fmt(kpis["mean_mw"], " MW"))
    c.metric("Period peak", fmt(kpis["max_mw"], " MW"))
    d.metric("Coverage", f"{kpis['coverage']:.1%}", help=f"{kpis['observed_slots']} of {kpis['expected_slots']} half-hour intervals")
    st.caption(f"Latest measurement: {display_time(latest['event_time_utc'])} · Published: {display_time(latest['publish_time_utc'])} · Source: {latest['source']}")
    if df.empty:
        st.info("No observations are available in the selected period.")
    else:
        # Reindex only for plotting so missing intervals appear as gaps, not data.
        grid = pd.date_range(start=start, end=end - timedelta(minutes=30), freq="30min", tz="UTC")
        chart = df.set_index("event_time_utc").reindex(grid)
        chart["local_time"] = chart.index.tz_convert(LONDON)
        fig = px.line(chart, x="local_time", y="demand_mw", labels={"local_time": "Time · Europe/London", "demand_mw": "Demand · MW"})
        fig.update_traces(connectgaps=False)
        fig.update_layout(margin=dict(l=5, r=5, t=25, b=5), height=360)
        st.plotly_chart(fig, use_container_width=True)
    st.caption(f"Estimated energy: {fmt(kpis['energy_mwh'], ' MWh')} from observed half-hours only; missing intervals are not filled.")

with historical:
    st.subheader("Historical demand")
    if df.empty:
        st.info("No observations are available in the selected period.")
    else:
        st.caption(f"{len(df):,} observations · {kpis['observed_slots']} of {kpis['expected_slots']} expected intervals")
        profile = df.groupby("local_hour", as_index=False)["demand_mw"].mean()
        st.plotly_chart(px.line(profile, x="local_hour", y="demand_mw", labels={"local_hour": "Local half-hour", "demand_mw": "Average demand · MW"}), use_container_width=True)
        table = df[["event_time_utc", "local_time", "demand_mw", "source"]].copy()
        st.dataframe(table, use_container_width=True, hide_index=True)
        st.download_button("Download CSV", table.to_csv(index=False).encode(), "energy-demand.csv", "text/csv")

with cube_tab:
    st.subheader("Electricity demand decision cube")
    st.caption("PostgreSQL OLAP grouping sets · London calendar · Uses observed half-hours only. This analysis is independent of the sidebar date filter.")
    try:
        years_response = get("/api/v1/cube", {"level": "year"})
        year_rows = years_response["data"]
        if not year_rows:
            st.info("No cube observations are available.")
        else:
            default_year = max(year_rows, key=lambda row: row["observed_slots"])["year"]
            years = sorted(row["year"] for row in year_rows)
            selected_year = st.selectbox("Cube year", years, index=years.index(default_year))
            year_data = next(row for row in year_rows if row["year"] == selected_year)
            a, b, c = st.columns(3)
            a.metric("Observed half-hours", f"{year_data['observed_slots']:,}")
            b.metric("Mean demand", fmt(year_data["mean_mw"], " MW"))
            c.metric("Observed energy estimate", fmt(year_data["observed_energy_mwh"] / 1_000_000, " TWh"))
            st.caption("Energy is demand × 0.5 hours for observed slots; gaps are not estimated. The year may be incomplete.")
            monthly = pd.DataFrame(get("/api/v1/cube", {"level": "year_month", "year": selected_year})["data"])
            st.plotly_chart(px.bar(monthly, x="month", y="mean_mw", hover_data=["observed_slots", "observed_energy_mwh"],
                                   labels={"month": "Month", "mean_mw": "Mean demand · MW"}, title="Monthly average demand"), use_container_width=True)
            months = sorted(monthly["month"].tolist())
            selected_month = st.selectbox("Cube month", months, format_func=lambda value: f"{value:02d}")
            hour_rows = get("/api/v1/cube", {"level": "year_month_hour", "year": selected_year, "month": selected_month})["data"]
            day_rows = get("/api/v1/cube", {"level": "year_month_day", "year": selected_year, "month": selected_month})["data"]
            if hour_rows:
                st.plotly_chart(px.bar(pd.DataFrame(hour_rows), x="local_hour", y="mean_mw", hover_data=["observed_slots"],
                                       labels={"local_hour": "Hour · Europe/London", "mean_mw": "Mean demand · MW"}, title="Average demand by local hour"), use_container_width=True)
            if day_rows:
                st.dataframe(pd.DataFrame(day_rows)[["local_date", "observed_slots", "mean_mw", "max_mw", "observed_energy_mwh"]], hide_index=True, use_container_width=True)
    except (requests.RequestException, ValueError, KeyError):
        st.error("The decision cube is unavailable. Apply the warehouse migration and refresh the API.")

with catalog_tab:
    st.subheader("Data catalog")
    st.caption("Curated project metadata and selected fields, maintained in the repository. This is not automatic discovery, complete lineage or a live availability check.")
    try:
        catalog_response = get("/api/v1/catalog")
        assets = catalog_response["assets"]
        if not assets:
            st.info("No catalog entries are available.")
        else:
            asset_by_id = {asset["id"]: asset for asset in assets}
            selected = st.selectbox("Dataset", list(asset_by_id), format_func=lambda value: f"{asset_by_id[value]['layer']} · {asset_by_id[value]['name']}")
            asset = asset_by_id[selected]
            st.write(asset["description"])
            st.markdown("**Location**")
            st.code(asset["location"])
            st.write(f"Technology: {asset['technology']}")
            st.write(f"Grain: {asset['grain']}")
            st.write(f"Updates: {asset['update']}")
            st.markdown("**Upstream lineage**")
            if asset["inputs"]:
                for item in asset["inputs"]:
                    st.write(f"{asset_by_id[item['asset']]['name']} — {item['relation']}")
            else:
                st.caption("No upstream asset is declared in this catalog.")
            st.markdown("**Documented fields**")
            if asset["fields"]:
                st.dataframe(pd.DataFrame(asset["fields"]), hide_index=True, use_container_width=True)
            else:
                st.caption("No field-level dictionary is declared for this asset.")
    except (requests.RequestException, ValueError, KeyError):
        st.error("The data catalog is unavailable. Check the API and catalog file.")

with live:
    st.subheader("Latest available observation")
    st.caption("REST polling is the available live mode. IRIS has not been connected. Refreshes every 60 seconds while this page is open.")
    @st.fragment(run_every=60)
    def live_view():
        try:
            result = get("/api/v1/demand/latest")
            item = result.get("data")
            if not item:
                st.info("No observations are available.")
                return
            if result.get("stale"):
                st.warning("Stale observation")
            st.metric("Demand", fmt(item["demand_mw"], " MW"))
            st.write(f"Measured: {display_time(item['event_time_utc'])}")
            st.write(f"Published: {display_time(item['publish_time_utc'])}")
            st.write(f"Source: {item['source']} · Age: {result['freshness_seconds'] / 60:,.0f} minutes")
        except (requests.RequestException, ValueError):
            st.error("Latest observation is temporarily unavailable.")
    live_view()

with forecasting:
    st.subheader("Next 24 hours · Experimental forecast")
    st.caption("Model estimates, separate from measured Elexon demand. Forecasts use verified historical observations; no missing inputs are filled.")
    if not forecasts["data"]:
        st.info("No forecast has been published yet. Generate a run after the required historical inputs are available.")
    else:
        metadata = forecasts["run"]
        st.warning("Experimental model · Not promoted for operational decisions. No prediction intervals have been calibrated.")
        if forecasts.get("expired"):
            st.error("This forecast has expired. Generate a new run with fresh inputs.")
        forecast_df = pd.DataFrame(forecasts["data"])
        forecast_df["target_time_utc"] = pd.to_datetime(forecast_df["target_time_utc"], utc=True).dt.tz_convert(LONDON)
        a, b, c = st.columns(3)
        a.metric("Mean estimate · MW", f"{forecast_df['predicted_mw'].mean():,.0f}")
        b.metric("Peak estimate · MW", f"{forecast_df['predicted_mw'].max():,.0f}")
        c.metric("Half-hour estimates", f"{len(forecast_df)} / {metadata['expected_slots']}")
        st.caption("Mean and peak use the available estimates only.")
        if metadata["published_slots"] < metadata["expected_slots"]:
            st.warning(f"Partial forecast: {metadata['published_slots']} of {metadata['expected_slots']} targets have all required inputs. Gaps are not estimated or interpolated.")
        with st.expander('Why are forecast slots missing?'):
            st.caption('Current warehouse recheck for a new issue time, not a reconstruction of the published forecast. No predictions are generated by this check.')
            try:
                diagnosis = get('/api/v1/forecasts/input-coverage')['data']
                if diagnosis:
                    st.write(f"Eligible now: {diagnosis['eligible_slots']} / {diagnosis['expected_slots']} · Checked for issue time: {display_time(diagnosis['forecast_origin_utc'])}")
                    labels = {'missing_observation': 'Observation absent from warehouse',
                              'unknown_publication_time': 'Publication time unknown',
                              'published_after_cutoff': 'Published after availability cutoff'}
                    issues = [{'Target · Europe/London': display_time(point['target_time_utc']),
                               'Required observation · UTC': issue['required_time_utc'],
                               'Lag · hours': issue['lag_hours'], 'Reason': labels[issue['reason']]}
                              for point in diagnosis['targets'] for issue in point['issues']]
                    if issues:
                        st.dataframe(pd.DataFrame(issues), hide_index=True, use_container_width=True)
                        st.caption('A target can lack more than one input. Recollect the required dates; only newly available real observations can repair these gaps without changing the model.')
                    else:
                        st.success('All required inputs are available for the current grid.')
                else:
                    st.info('Publish a model run before checking its input contract.')
            except (requests.RequestException, ValueError, KeyError):
                st.warning('Input availability diagnostics are temporarily unavailable.')
        st.caption(f"Issued: {display_time(metadata['forecast_origin_utc'])} · Generated: {display_time(metadata['generated_at_utc'])} · Profile: {metadata['feature_set']}")
        st.caption(f"Model: {metadata['model_version']} · Independent of the sidebar history filter.")
        origin = pd.Timestamp(metadata["forecast_origin_utc"]).floor("30min")
        grid = pd.date_range(origin + pd.Timedelta(minutes=30), periods=48, freq="30min").tz_convert(LONDON)
        chart = forecast_df.set_index("target_time_utc").reindex(grid).rename_axis("target_time_utc").reset_index()
        fig = px.line(chart, x="target_time_utc", y="predicted_mw", markers=True,
                      labels={"target_time_utc": "Target time · Europe/London", "predicted_mw": "Predicted demand · MW"})
        fig.update_traces(line=dict(color="#e89b36", dash="dash"), connectgaps=False)
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(forecast_df[["target_time_utc", "predicted_mw", "horizon_steps"]], use_container_width=True, hide_index=True,
                     column_config={"predicted_mw": st.column_config.NumberColumn("Predicted demand · MW", format="%.1f")})
        st.download_button("Download forecast CSV", forecast_df.to_csv(index=False).encode(), "energy-experimental-forecast.csv", "text/csv")

    st.subheader("Prospective evaluation · Forecast vs observed")
    scores = evaluation.get("data")
    if not scores or not scores["scored_slots"]:
        st.info("Waiting for measured targets to arrive. No prospective error is available yet.")
    else:
        st.caption(f"Evaluated issue: {display_time(scores['forecast_origin_utc'])} · Model: {scores['model_version']}")
        a, b, c = st.columns(3)
        a.metric("MAE · MW", fmt(scores["mae_mw"]))
        b.metric("RMSE · MW", fmt(scores["rmse_mw"]))
        c.metric("Scored / published", f"{scores['scored_slots']} / {scores['published_slots']}")
        st.caption(f"First available actuals are frozen at evaluation; later revisions do not overwrite scores. Last evaluation: {display_time(scores['last_evaluated_at_utc'])}")
        st.write(f"Baseline MAE · 48h: {fmt(scores['baseline_48h_mae_mw'], ' MW')} ({scores['baseline_48h_slots']} matched) · Weekly: {fmt(scores['baseline_weekly_mae_mw'], ' MW')} ({scores['baseline_weekly_slots']} matched)")
        paired = pd.DataFrame(evaluation["points"])
        paired["target_time_utc"] = pd.to_datetime(paired["target_time_utc"], utc=True).dt.tz_convert(LONDON)
        grid = pd.date_range(pd.Timestamp(scores["forecast_origin_utc"]).floor("30min") + pd.Timedelta(minutes=30), periods=48, freq="30min").tz_convert(LONDON)
        paired_chart = paired.set_index("target_time_utc").reindex(grid).rename_axis("target_time_utc").reset_index()
        fig = px.line(paired_chart, x="target_time_utc", y=["predicted_mw", "actual_mw"], markers=True,
                      labels={"target_time_utc": "Target time · Europe/London", "value": "Demand · MW", "variable": "Series"})
        fig.update_traces(connectgaps=False)
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(paired, hide_index=True, use_container_width=True)

with operations:
    st.subheader("Pipeline & data quality")
    st.caption("Only recorded warehouse runs and observed coverage are shown. Component health and Kafka lag are not yet available here.")
    st.markdown("**Recent warehouse runs**")
    if pipeline_data["data"]:
        st.dataframe(pd.DataFrame(pipeline_data["data"]), hide_index=True, use_container_width=True)
    else:
        st.info("No pipeline runs have been recorded.")
    st.markdown("**Latest recorded London-day coverage**")
    if quality_data["data"]:
        coverage = pd.DataFrame(quality_data["data"])
        st.dataframe(coverage, hide_index=True, use_container_width=True, column_config={"coverage": st.column_config.NumberColumn("Coverage", format="%.2f")})
    else:
        st.info("No coverage records are available.")
