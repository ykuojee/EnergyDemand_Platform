import { useMemo, useState } from "react";
import { ArrowUpRight, Clock3, Gauge, Layers3, Waves, Zap } from "lucide-react";
import {
  DataState,
  ExportButton,
  Message,
  Metric,
  ObservationTable,
  Panel,
  Status,
} from "../components/ui";
import { DemandChart, Heatmap, ProfileChart } from "../components/charts";
import { useData } from "../lib/query";
import {
  dayLabel,
  downloadCsv,
  halfHourGrid,
  hourlyProfile,
  interval,
  number,
  percent,
  when,
} from "../lib/data";
import type { History, Kpis, Latest, Range } from "../types";

export default function Overview({
  range,
  latest,
  analytics = false,
}: {
  range: Range;
  latest?: Latest;
  analytics?: boolean;
}) {
  let bounds: { start: string; end: string } | null = null,
    rangeError: Error | null = null;
  try {
    bounds = interval(range);
  } catch (e) {
    rangeError = e as Error;
  }
  const query = bounds ? new URLSearchParams(bounds).toString() : "";
  const kpis = useData<Kpis>(`/kpis?${query}`, !!bounds);
  const history = useData<History>(
    `/demand/history?${query}&limit=20000`,
    !!bounds,
  );
  const rows = history.data?.data || [];
  const chart = useMemo(
    () =>
      bounds
        ? halfHourGrid(
            rows,
            bounds.start,
            bounds.end,
            (row) => row.event_time_utc,
          ).map((p) => ({ time: p.time, demand: p.row?.demand_mw ?? null }))
        : [],
    [rows, bounds?.start, bounds?.end],
  );
  const profile = useMemo(() => hourlyProfile(rows), [rows]);
  const [showTable, setShowTable] = useState(false),
    [page, setPage] = useState(0);
  const measure = latest?.data,
    stats = kpis.data;
  return (
    <>
      {!analytics && (
        <div className="overview-banner">
          <div className="banner-symbol">
            <Zap size={25} strokeWidth={1.5} />
          </div>
          <div>
            <span className="eyebrow">GREAT BRITAIN · ACTUAL TOTAL LOAD</span>
            <h2>A clearer view of electricity demand.</h2>
            <p>
              Explore the signals behind the grid, from observed load to
              tomorrow’s estimates.
            </p>
          </div>
          <a href="#/forecasting" className="banner-link">
            Explore forecasts
            <ArrowUpRight size={17} />
          </a>
        </div>
      )}
      {rangeError && <Message tone="error">{rangeError.message}</Message>}
      {kpis.error && (
        <Message tone="error">
          Period indicators unavailable: {kpis.error.message}
        </Message>
      )}
      <div className="metrics-grid">
        <Metric
          accent
          label="Latest observed demand"
          value={number(
            measure?.demand_mw != null ? measure.demand_mw / 1000 : null,
            2,
          )}
          unit="GW"
          icon={<Zap size={18} />}
          detail={
            measure
              ? when(measure.event_time_utc, true)
              : "Awaiting source observations"
          }
        />
        <Metric
          label="Period average"
          value={number(
            stats?.mean_mw != null ? stats.mean_mw / 1000 : null,
            2,
          )}
          unit="GW"
          icon={<Waves size={18} />}
          detail={`${number(stats?.observed_slots)} observed half-hours`}
        />
        <Metric
          label="Period peak"
          value={number(stats?.max_mw != null ? stats.max_mw / 1000 : null, 2)}
          unit="GW"
          icon={<Gauge size={18} />}
          detail={
            stats?.peak_time_utc
              ? when(stats.peak_time_utc, true)
              : "No peak recorded"
          }
        />
        <Metric
          label="Data coverage"
          value={stats ? number(stats.coverage * 100, 1) : "—"}
          unit="%"
          icon={<Layers3 size={18} />}
          detail={
            stats
              ? `${number(stats.observed_slots)} / ${number(stats.expected_slots)} expected slots`
              : "Selected London calendar days"
          }
        />
      </div>
      <div className="overview-main-grid">
        <Panel
          title={
            analytics
              ? "Demand across your selected period"
              : "The demand curve"
          }
          eyebrow="OBSERVED ELECTRICITY LOAD"
          action={
            <ExportButton
              disabled={!rows.length}
              onClick={() => downloadCsv(rows, "elexon-demand.csv")}
            />
          }
        >
          <div className="chart-context">
            <div className="legend">
              <span className="legend-dot green" />
              Actual demand <span className="text-muted">· MW</span>
            </div>
            <span>
              {bounds &&
                `${dayLabel(bounds.start)} — ${dayLabel(new Date(Date.parse(bounds.end) - 1).toISOString())}`}
            </span>
          </div>
          <DataState
            pending={history.isPending && !!bounds}
            error={rangeError || history.error}
            empty={!rows.length}
          >
            <DemandChart data={chart} height={analytics ? 360 : 300} brush />
          </DataState>
          {history.data?.has_more && (
            <Message tone="warning">
              This response is truncated. Narrow the period before interpreting
              this chart.
            </Message>
          )}
          <div className="chart-foot">
            <span>
              <span className="small-square" />
              Missing half-hours remain gaps
            </span>
            <span>Times shown in Europe/London</span>
          </div>
        </Panel>
        <aside className="source-card">
          <div className="source-card-top">
            <span className="eyebrow">SOURCE PULSE</span>
            <Clock3 size={18} />
          </div>
          <Status tone={!measure ? "muted" : latest?.stale ? "amber" : "green"}>
            {!measure
              ? "No observations"
              : latest?.stale
                ? "Delayed observation"
                : "Within freshness threshold"}
          </Status>
          <h3>
            Real data.
            <br />
            Visible provenance.
          </h3>
          <p>
            Elexon BMRS provides the observed total electricity load for Great
            Britain.
          </p>
          <dl>
            <div>
              <dt>Latest measurement</dt>
              <dd>{when(measure?.event_time_utc, true)}</dd>
            </div>
            <div>
              <dt>Published by source</dt>
              <dd>{when(measure?.publish_time_utc, true)}</dd>
            </div>
            <div>
              <dt>Observation age</dt>
              <dd>
                {latest?.freshness_seconds != null
                  ? `${number(latest.freshness_seconds / 60)} minutes`
                  : "Not available"}
              </dd>
            </div>
          </dl>
          <a href="#/quality">
            Inspect data quality
            <ArrowUpRight size={15} />
          </a>
        </aside>
      </div>
      <div className="overview-bottom-grid">
        <Panel
          title="When demand builds"
          eyebrow="AVERAGE DAILY PROFILE"
          action={<span className="subtle-label">London time</span>}
        >
          <DataState
            pending={history.isPending && !!bounds}
            error={history.error}
            empty={!rows.length}
          >
            <ProfileChart data={profile} />
          </DataState>
          <p className="panel-note">
            Means use available observations at each local hour.
          </p>
        </Panel>
        <Panel
          title="The rhythm of the week"
          eyebrow="DEMAND BY DAY & HOUR"
          action={<span className="subtle-label">MW</span>}
        >
          <DataState
            pending={history.isPending && !!bounds}
            error={history.error}
            empty={!rows.length}
          >
            <Heatmap rows={rows} />
          </DataState>
        </Panel>
      </div>
      <div className="period-summary">
        <div>
          <span className="summary-icon">
            <Waves size={20} />
          </span>
          <div>
            <strong>
              {number(
                stats?.energy_mwh != null ? stats.energy_mwh / 1000 : null,
                2,
              )}{" "}
              GWh
            </strong>
            <span>Energy from observed half-hours only</span>
          </div>
        </div>
        <p>
          {stats
            ? `${percent(stats.coverage)} of the selected period is observed.`
            : "Period coverage not available."}{" "}
          Missing intervals are excluded from the energy estimate.
        </p>
        <a href="#/cube">
          Explore the decision cube
          <ArrowUpRight size={16} />
        </a>
      </div>
      {analytics && (
        <Panel
          title="Observation explorer"
          eyebrow="SOURCE RECORDS"
          action={
            <button
              className="button button-quiet"
              onClick={() => {
                setShowTable((v) => !v);
                setPage(0);
              }}
            >
              {showTable ? "Hide records" : "Show records"}
            </button>
          }
        >
          {showTable ? (
            <>
              <ObservationTable rows={rows.slice(page * 20, page * 20 + 20)} />
              <div className="pagination">
                <span>
                  {rows.length ? page * 20 + 1 : 0}–
                  {Math.min(rows.length, page * 20 + 20)} of{" "}
                  {number(rows.length)}
                </span>
                <button
                  className="button"
                  disabled={!page}
                  onClick={() => setPage((v) => v - 1)}
                >
                  Previous
                </button>
                <button
                  className="button"
                  disabled={(page + 1) * 20 >= rows.length}
                  onClick={() => setPage((v) => v + 1)}
                >
                  Next
                </button>
              </div>
            </>
          ) : (
            <p className="panel-note">
              Inspect exact measurements, publication timestamps and export the
              selected period.
            </p>
          )}
        </Panel>
      )}
    </>
  );
}
