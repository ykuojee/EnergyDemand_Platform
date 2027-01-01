import type { CubeRow, Demand, Range } from "../types";

export function cubeSummary(rows: CubeRow[]) {
  const slots = rows.reduce((sum, row) => sum + row.observed_slots, 0);
  const completeDemand =
    slots > 0 && rows.every((row) => row.sum_demand_mw != null);
  const completeEnergy =
    slots > 0 && rows.every((row) => row.observed_energy_mwh != null);
  return {
    slots,
    mean: completeDemand
      ? rows.reduce((sum, row) => sum + (row.sum_demand_mw ?? 0), 0) / slots
      : null,
    energyGwh: completeEnergy
      ? rows.reduce((sum, row) => sum + (row.observed_energy_mwh ?? 0), 0) /
        1000
      : null,
  };
}

export const LONDON = "Europe/London";
export const number = (value: number | null | undefined, digits = 0) =>
  value == null || !Number.isFinite(value)
    ? "—"
    : new Intl.NumberFormat("en-GB", {
        maximumFractionDigits: digits,
        minimumFractionDigits: digits,
      }).format(value);
export const percent = (value: number | null | undefined) =>
  value == null ? "—" : `${number(value * 100, 1)}%`;
export const when = (value: string | null | undefined, short = false) =>
  !value
    ? "Not available"
    : new Intl.DateTimeFormat("en-GB", {
        timeZone: LONDON,
        day: "2-digit",
        month: "short",
        ...(short ? {} : { year: "numeric" }),
        hour: "2-digit",
        minute: "2-digit",
        timeZoneName: "short",
      }).format(new Date(value));
export const dayLabel = (value: string) =>
  new Intl.DateTimeFormat("en-GB", {
    timeZone: LONDON,
    day: "numeric",
    month: "short",
  }).format(new Date(value));
export const timeLabel = (value: string) =>
  new Intl.DateTimeFormat("en-GB", {
    timeZone: LONDON,
    hour: "2-digit",
    minute: "2-digit",
  }).format(new Date(value));
export const londonDay = (value: string) => {
  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone: LONDON,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).formatToParts(new Date(value));
  const part = (type: string) => parts.find((p) => p.type === type)!.value;
  return `${part("year")}-${part("month")}-${part("day")}`;
};
export const addDays = (day: string, days: number) =>
  new Date(Date.parse(`${day}T00:00:00Z`) + days * 86_400_000)
    .toISOString()
    .slice(0, 10);
export function londonMidnight(day: string) {
  const midnight = new Date(`${day}T00:00:00Z`);
  const zone = new Intl.DateTimeFormat("en-GB", {
    timeZone: LONDON,
    timeZoneName: "shortOffset",
  })
    .formatToParts(midnight)
    .find((p) => p.type === "timeZoneName")!.value;
  const match = zone.match(/GMT([+-])(\d+)(?::(\d+))?/);
  const offset = match
    ? (match[1] === "+" ? 1 : -1) * (+match[2] * 60 + +(match[3] || 0))
    : 0;
  return new Date(midnight.getTime() - offset * 60000).toISOString();
}
export function interval(range: Range) {
  const start = londonMidnight(range.from),
    end = londonMidnight(addDays(range.through, 1));
  const days = (Date.parse(end) - Date.parse(start)) / 86_400_000;
  if (!(days > 0 && days <= 366))
    throw new Error("Choose a valid period of at most 365 calendar days.");
  return { start, end };
}
export function halfHourGrid<T>(
  rows: T[],
  start: string,
  end: string,
  time: (row: T) => string,
) {
  const byTime = new Map(rows.map((row) => [Date.parse(time(row)), row]));
  const data: { time: string; row: T | null }[] = [];
  for (let t = Date.parse(start); t < Date.parse(end); t += 1_800_000)
    data.push({ time: new Date(t).toISOString(), row: byTime.get(t) ?? null });
  return data;
}
export function forecastGrid<T>(
  rows: T[],
  origin: string,
  time: (row: T) => string,
) {
  const start =
    Math.floor(Date.parse(origin) / 1_800_000) * 1_800_000 + 1_800_000;
  return halfHourGrid(
    rows,
    new Date(start).toISOString(),
    new Date(start + 48 * 1_800_000).toISOString(),
    time,
  );
}
export function hourlyProfile(rows: Demand[]) {
  const result = Array.from({ length: 24 }, (_, hour) => ({
    hour,
    mean: null as number | null,
    count: 0,
    sum: 0,
  }));
  rows.forEach((row) => {
    const hour = +new Intl.DateTimeFormat("en-GB", {
      timeZone: LONDON,
      hour: "2-digit",
      hourCycle: "h23",
    }).format(new Date(row.event_time_utc));
    const cell = result[hour];
    cell.sum += row.demand_mw;
    cell.count++;
  });
  return result.map((cell) => ({
    ...cell,
    mean: cell.count ? cell.sum / cell.count : null,
  }));
}
export function demandHeatmap(rows: Demand[]) {
  const cells = Array.from({ length: 168 }, (_, index) => ({
    day: Math.floor(index / 24),
    hour: index % 24,
    mean: null as number | null,
    count: 0,
    sum: 0,
  }));
  const days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
  const fmt = new Intl.DateTimeFormat("en-GB", {
    timeZone: LONDON,
    weekday: "short",
    hour: "2-digit",
    hourCycle: "h23",
  });
  rows.forEach((row) => {
    const parts = fmt.formatToParts(new Date(row.event_time_utc));
    const d = days.indexOf(parts.find((p) => p.type === "weekday")!.value);
    const h = +parts.find((p) => p.type === "hour")!.value;
    const cell = cells[d * 24 + h];
    cell.count++;
    cell.sum += row.demand_mw;
  });
  return cells.map((c) => ({ ...c, mean: c.count ? c.sum / c.count : null }));
}
export function csvText(rows: Record<string, unknown>[]) {
  if (!rows.length) return "";
  const headers = Object.keys(rows[0]);
  const escape = (value: unknown) => {
    let text = value == null ? "" : String(value);
    if (typeof value === "string" && /^[=+@\-\t\r]/.test(text))
      text = `'${text}`;
    return `"${text.replaceAll('"', '""')}"`;
  };
  return [
    headers.map(escape).join(","),
    ...rows.map((row) => headers.map((key) => escape(row[key])).join(",")),
  ].join("\r\n");
}
export function downloadCsv(rows: object[], name: string) {
  if (!rows.length) return;
  const url = URL.createObjectURL(
    new Blob(["\ufeff", csvText(rows as Record<string, unknown>[])], {
      type: "text/csv;charset=utf-8;",
    }),
  );
  const link = document.createElement("a");
  link.href = url;
  link.download = name;
  link.click();
  URL.revokeObjectURL(url);
}
