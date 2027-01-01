import { useId, useState } from "react";
import {
  Area,
  CartesianGrid,
  XAxis,
  YAxis,
  Tooltip,
  ResponsiveContainer,
  Brush,
  Bar,
  BarChart,
  Line,
  ComposedChart,
} from "recharts";
import type { Demand } from "../types";
import { demandHeatmap, number, when, dayLabel, timeLabel } from "../lib/data";

export interface ChartPoint {
  time: string;
  demand?: number | null;
  forecast?: number | null;
  actual?: number | null;
}
export function DemandChart({
  data,
  forecast = false,
  brush = false,
  height = 300,
  evaluation = false,
}: {
  data: ChartPoint[];
  forecast?: boolean;
  brush?: boolean;
  height?: number;
  evaluation?: boolean;
}) {
  const id = useId().replaceAll(":", "");
  const shortHorizon =
    data.length > 0 &&
    Date.parse(data[data.length - 1].time) - Date.parse(data[0].time) <=
      36 * 3_600_000;
  const tickLabel = shortHorizon ? timeLabel : dayLabel;
  return (
    <div
      className="chart"
      style={{ height }}
      role="img"
      aria-label={
        evaluation
          ? "Published forecast compared with observed demand. Missing slots remain gaps."
          : forecast
            ? "Experimental demand forecast. Missing estimates remain gaps."
            : "Observed electricity demand. Missing observations remain gaps."
      }
    >
      <ResponsiveContainer width="100%" height="100%" minWidth={0}>
        <ComposedChart
          data={data}
          margin={{ top: 16, right: 14, left: -10, bottom: 0 }}
          accessibilityLayer
        >
          <defs>
            <linearGradient id={`green-${id}`} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="#398c6b" stopOpacity={0.2} />
              <stop offset="100%" stopColor="#398c6b" stopOpacity={0.015} />
            </linearGradient>
            <linearGradient id={`orange-${id}`} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="#cf8b4f" stopOpacity={0.22} />
              <stop offset="100%" stopColor="#cf8b4f" stopOpacity={0.01} />
            </linearGradient>
          </defs>
          <CartesianGrid
            strokeDasharray="3 5"
            vertical={false}
            stroke="#e8ece7"
          />
          <XAxis
            dataKey="time"
            tickFormatter={tickLabel}
            minTickGap={45}
            tick={{ fill: "#7a877e", fontSize: 11 }}
            axisLine={false}
            tickLine={false}
            dy={10}
          />
          <YAxis
            tickFormatter={(v) => `${number(v / 1000, 0)}k`}
            tick={{ fill: "#7a877e", fontSize: 11 }}
            axisLine={false}
            tickLine={false}
            domain={["auto", "auto"]}
            width={58}
          />
          <Tooltip
            labelFormatter={(label) => when(String(label))}
            formatter={(value, name) => [
              value == null ? "Missing" : `${number(Number(value), 1)} MW`,
              String(name),
            ]}
            contentStyle={{
              border: "1px solid #e1e7df",
              borderRadius: 12,
              boxShadow: "0 8px 32px #123c3212",
              fontSize: 12,
            }}
          />
          {!forecast && !evaluation && (
            <Area
              type="linear"
              name="Observed demand"
              dataKey="demand"
              stroke="#277655"
              strokeWidth={2}
              fill={`url(#green-${id})`}
              connectNulls={false}
              isAnimationActive={false}
              activeDot={{ r: 5, stroke: "#fff", strokeWidth: 2 }}
            />
          )}
          {forecast && (
            <Area
              type="linear"
              name="Experimental forecast"
              dataKey="forecast"
              stroke="#c28144"
              strokeWidth={2}
              fill={`url(#orange-${id})`}
              connectNulls={false}
              dot={{ r: 2.5, fill: "#c28144", strokeWidth: 0 }}
              isAnimationActive={false}
            />
          )}
          {evaluation && (
            <>
              <Line
                type="linear"
                dataKey="forecast"
                name="Published forecast"
                stroke="#c28144"
                strokeWidth={2}
                connectNulls={false}
                dot={{ r: 3 }}
                isAnimationActive={false}
              />
              <Line
                type="linear"
                dataKey="actual"
                name="Observed demand"
                stroke="#277655"
                strokeWidth={2}
                connectNulls={false}
                dot={{ r: 3 }}
                isAnimationActive={false}
              />
            </>
          )}
          {brush && (
            <Brush
              dataKey="time"
              height={22}
              stroke="#d3ddd3"
              fill="#f7faf6"
              travellerWidth={7}
              tickFormatter={tickLabel}
            />
          )}
        </ComposedChart>
      </ResponsiveContainer>
    </div>
  );
}
export function ProfileChart({
  data,
  height = 215,
}: {
  data: { hour: number; mean: number | null }[];
  height?: number;
}) {
  return (
    <div
      className="chart"
      style={{ height }}
      role="img"
      aria-label="Average observed demand by London hour"
    >
      <ResponsiveContainer width="100%" height="100%" minWidth={0}>
        <BarChart
          data={data}
          margin={{ top: 12, right: 5, left: -14, bottom: 0 }}
          accessibilityLayer
        >
          <CartesianGrid vertical={false} stroke="#edf0eb" />
          <XAxis
            dataKey="hour"
            tickFormatter={(v) => `${v}:00`}
            tick={{ fontSize: 10, fill: "#7a877e" }}
            tickLine={false}
            axisLine={false}
            interval={5}
          />
          <YAxis
            tickFormatter={(v) => `${number(v / 1000)}k`}
            tick={{ fontSize: 10, fill: "#7a877e" }}
            tickLine={false}
            axisLine={false}
            width={56}
          />
          <Tooltip
            formatter={(v) => [`${number(Number(v), 1)} MW`, "Observed mean"]}
            labelFormatter={(v) => `${v}:00 · London`}
            contentStyle={{
              borderRadius: 10,
              border: "1px solid #e1e7df",
              fontSize: 12,
            }}
          />
          <Bar
            dataKey="mean"
            fill="#689678"
            radius={[3, 3, 0, 0]}
            isAnimationActive={false}
          />
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}
export function Heatmap({ rows }: { rows: Demand[] }) {
  const cells = demandHeatmap(rows),
    values = cells.flatMap((c) => (c.mean == null ? [] : [c.mean]));
  const min = Math.min(...values),
    max = Math.max(...values);
  const [selected, setSelected] = useState<number | null>(null);
  const cell = selected == null ? null : cells[selected];
  const days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
  return (
    <div className="heatmap-wrap">
      <div className="heatmap-scroll">
        <div className="heatmap">
          <div />
          <div className="heatmap-hours">
            {Array.from({ length: 24 }, (_, h) => (
              <span key={h}>
                {h % 3 === 0 ? `${String(h).padStart(2, "0")}` : ""}
              </span>
            ))}
          </div>
          {days.map((day, d) => (
            <div className="heatmap-row" key={day}>
              <span className="heatmap-day">{day}</span>
              <div className="heatmap-cells">
                {cells.slice(d * 24, (d + 1) * 24).map((c, h) => (
                  <button
                    key={h}
                    className={`heat-cell ${selected === d * 24 + h ? "selected" : ""}`}
                    style={{
                      background:
                        c.mean == null
                          ? "#edf0ea"
                          : `hsl(146 28% ${86 - ((c.mean - min) / (max - min || 1)) * 57}%)`,
                    }}
                    aria-label={`${day} ${h}:00, ${c.mean == null ? "no observations" : `${number(c.mean)} MW from ${c.count} observations`}`}
                    title={`${day} ${h}:00 · ${c.mean == null ? "No observations" : `${number(c.mean)} MW`}`}
                    onClick={() => setSelected(d * 24 + h)}
                  />
                ))}
              </div>
            </div>
          ))}
        </div>
      </div>
      <div className="heatmap-footer">
        <span>
          {cell
            ? `${days[cell.day]} ${cell.hour}:00 · ${cell.mean == null ? "No observations" : `${number(cell.mean)} MW · ${cell.count} observations`}`
            : "Select a cell to inspect its observed mean."}
        </span>
        <div className="heatmap-legend">
          Lower
          <span />
          Higher
        </div>
      </div>
    </div>
  );
}
