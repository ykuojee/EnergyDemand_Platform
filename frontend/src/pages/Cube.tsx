import { useState } from "react";
import { Layers3 } from "lucide-react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import {
  DataState,
  ExportButton,
  Message,
  Panel,
  Status,
} from "../components/ui";
import { useData } from "../lib/query";
import { cubeSummary, downloadCsv, number } from "../lib/data";
import type { CubeRow } from "../types";

export const LEVELS: Record<string, { label: string; dimensions: string[] }> = {
  total: { label: "Entire dataset", dimensions: [] },
  year: { label: "Year", dimensions: ["year"] },
  year_month: { label: "Year & month", dimensions: ["year", "month"] },
  year_month_day: { label: "Calendar day", dimensions: ["year", "month"] },
  year_month_day_hour: { label: "Day & hour", dimensions: ["year", "month"] },
  year_month_hour: { label: "Month & hour", dimensions: ["year", "month"] },
  year_hour: { label: "Year & hour", dimensions: ["year"] },
  hour: { label: "Hour of day", dimensions: [] },
  month: { label: "Month of year", dimensions: ["month"] },
  month_hour: { label: "Month & hour of day", dimensions: ["month"] },
  weekday: { label: "Day of week", dimensions: ["weekday"] },
  weekday_hour: { label: "Weekday & hour", dimensions: ["weekday"] },
  year_month_weekday_hour: {
    label: "Month, weekday & hour",
    dimensions: ["year", "month", "weekday"],
  },
};
export function cubeQuery(
  level: string,
  year: string,
  month: string,
  weekday: string,
) {
  const params = new URLSearchParams({ level, limit: "10000" });
  for (const [key, value] of Object.entries({ year, month, weekday }))
    if (value && LEVELS[level].dimensions.includes(key)) params.set(key, value);
  return params.toString();
}
const weekdayNames = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
function groupLabel(row: CubeRow) {
  return (
    [
      row.local_date || (row.year ? String(row.year) : ""),
      row.local_date
        ? ""
        : row.month
          ? new Intl.DateTimeFormat("en", { month: "short" }).format(
              new Date(2025, row.month - 1, 1),
            )
          : "",
      row.weekday ? weekdayNames[row.weekday - 1] : "",
      row.local_hour != null
        ? `${String(row.local_hour).padStart(2, "0")}:00`
        : "",
    ]
      .filter(Boolean)
      .join(" · ") || "All observations"
  );
}
export default function Cube() {
  const [level, setLevel] = useState("year_month"),
    [year, setYear] = useState(""),
    [month, setMonth] = useState(""),
    [weekday, setWeekday] = useState(""),
    [page, setPage] = useState(0);
  const query = useData<{ data: CubeRow[]; has_more: boolean }>(
      `/cube?${cubeQuery(level, year, month, weekday)}`,
    ),
    rows = query.data?.data || [];
  const dimensions = LEVELS[level].dimensions;
  const { slots, mean, energyGwh } = cubeSummary(rows);
  const updateLevel = (value: string) => {
    setLevel(value);
    setPage(0);
  };
  const years = useData<{ data: CubeRow[] }>("/cube?level=year&limit=10000");
  return (
    <>
      <div className="section-banner">
        <Layers3 size={24} />
        <div>
          <strong>One dataset. Thirteen ways to explore it.</strong>
          <p>
            Roll up and drill into time, with weighted measures calculated from
            observed half-hours.
          </p>
        </div>
        <Status tone="green">PostgreSQL cube</Status>
      </div>
      <div className="cube-toolbar">
        <label>
          Aggregation level
          <select value={level} onChange={(e) => updateLevel(e.target.value)}>
            {Object.entries(LEVELS).map(([key, v]) => (
              <option key={key} value={key}>
                {v.label}
              </option>
            ))}
          </select>
        </label>
        <label>
          Year
          <select
            value={year}
            disabled={!dimensions.includes("year")}
            onChange={(e) => {
              setYear(e.target.value);
              setPage(0);
            }}
          >
            <option value="">All years</option>
            {years.data?.data.map((r) => (
              <option key={r.year} value={r.year!}>
                {r.year}
              </option>
            ))}
          </select>
        </label>
        <label>
          Month
          <select
            value={month}
            disabled={!dimensions.includes("month")}
            onChange={(e) => {
              setMonth(e.target.value);
              setPage(0);
            }}
          >
            <option value="">All months</option>
            {Array.from({ length: 12 }, (_, i) => (
              <option key={i} value={i + 1}>
                {new Intl.DateTimeFormat("en", { month: "long" }).format(
                  new Date(2025, i, 1),
                )}
              </option>
            ))}
          </select>
        </label>
        <label>
          Weekday
          <select
            value={weekday}
            disabled={!dimensions.includes("weekday")}
            onChange={(e) => {
              setWeekday(e.target.value);
              setPage(0);
            }}
          >
            <option value="">All weekdays</option>
            {weekdayNames.map((d, i) => (
              <option key={d} value={i + 1}>
                {d}
              </option>
            ))}
          </select>
        </label>
        <ExportButton
          disabled={!rows.length}
          onClick={() => downloadCsv(rows, "decision-cube.csv")}
        />
      </div>
      <Panel
        title={`${LEVELS[level].label} · observed demand`}
        eyebrow="MULTIDIMENSIONAL EXPLORER"
        action={
          <span className="subtle-label">{number(rows.length)} groups</span>
        }
      >
        <DataState
          pending={query.isPending}
          error={query.error}
          empty={!rows.length || !slots}
          message="No cube groups match these filters."
        >
          <div className="cube-stats">
            <div>
              <span>Weighted mean</span>
              <strong>
                {number(mean, 1)} <small>MW</small>
              </strong>
            </div>
            <div>
              <span>Observed intervals</span>
              <strong>{number(slots)}</strong>
            </div>
            <div>
              <span>Energy from observed slots</span>
              <strong>
                {number(energyGwh, 2)} <small>GWh</small>
              </strong>
            </div>
          </div>
          <div
            className="chart"
            style={{ height: 300 }}
            role="img"
            aria-label="Mean demand by selected cube group"
          >
            <ResponsiveContainer width="100%" height="100%" minWidth={0}>
              <BarChart
                data={rows
                  .slice(0, 32)
                  .map((r) => ({ ...r, label: groupLabel(r) }))}
                margin={{ left: 0, right: 15, top: 20, bottom: 30 }}
                accessibilityLayer
              >
                <CartesianGrid vertical={false} stroke="#e8ece7" />
                <XAxis
                  dataKey="label"
                  tick={{ fontSize: 10, fill: "#7a877e" }}
                  interval="preserveStartEnd"
                  axisLine={false}
                  tickLine={false}
                />
                <YAxis
                  tickFormatter={(v) => `${number(v / 1000)}k`}
                  axisLine={false}
                  tickLine={false}
                  tick={{ fontSize: 11, fill: "#7a877e" }}
                />
                <Tooltip
                  formatter={(v) => [
                    `${number(Number(v), 1)} MW`,
                    "Mean demand",
                  ]}
                  contentStyle={{
                    borderRadius: 10,
                    fontSize: 12,
                    border: "1px solid #e1e7df",
                  }}
                />
                <Bar
                  dataKey="mean_mw"
                  fill="#568669"
                  radius={[5, 5, 0, 0]}
                  isAnimationActive={false}
                />
              </BarChart>
            </ResponsiveContainer>
          </div>
          <p className="panel-note">
            {rows.length > 32 ? "Chart shows the first 32 groups. " : ""}
            Measures use observed intervals only; no missing energy is
            estimated.
          </p>
          {query.data?.has_more && (
            <Message tone="warning">
              The query is truncated. Narrow the filters; totals above describe
              only the returned groups.
            </Message>
          )}
          <div className="table-scroll">
            <table>
              <thead>
                <tr>
                  <th>Time group</th>
                  <th>Observed slots</th>
                  <th>Mean · MW</th>
                  <th>Minimum · MW</th>
                  <th>Maximum · MW</th>
                  <th>Energy · MWh</th>
                </tr>
              </thead>
              <tbody>
                {rows.slice(page * 15, page * 15 + 15).map((r, i) => (
                  <tr key={`${groupLabel(r)}-${i}`}>
                    <td>
                      <strong>{groupLabel(r)}</strong>
                    </td>
                    <td>{number(r.observed_slots)}</td>
                    <td>{number(r.mean_mw, 1)}</td>
                    <td>{number(r.min_mw, 1)}</td>
                    <td>{number(r.max_mw, 1)}</td>
                    <td>{number(r.observed_energy_mwh, 1)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="pagination">
            <span>
              Page {page + 1} of {Math.max(1, Math.ceil(rows.length / 15))}
            </span>
            <button
              className="button"
              disabled={!page}
              onClick={() => setPage((p) => p - 1)}
            >
              Previous
            </button>
            <button
              className="button"
              disabled={(page + 1) * 15 >= rows.length}
              onClick={() => setPage((p) => p + 1)}
            >
              Next
            </button>
          </div>
        </DataState>
      </Panel>
    </>
  );
}
