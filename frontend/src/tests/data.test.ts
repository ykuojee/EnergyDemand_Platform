import { describe, expect, it } from "vitest";
import {
  csvText,
  demandHeatmap,
  forecastGrid,
  halfHourGrid,
  hourlyProfile,
  interval,
  londonDay,
  number,
} from "../lib/data";
import { cubeQuery } from "../pages/Cube";
import { cubeSummary } from "../lib/data";
import type { CubeRow } from "../types";

it("weights cube means by observations and preserves unknown empty aggregates", () => {
  const row = (slots: number, sum: number | null, energy: number | null) =>
    ({
      observed_slots: slots,
      sum_demand_mw: sum,
      observed_energy_mwh: energy,
    }) as CubeRow;
  expect(cubeSummary([row(1, 100, 50), row(3, 900, 450)])).toEqual({
    slots: 4,
    mean: 250,
    energyGwh: 0.5,
  });
  expect(cubeSummary([row(0, null, null)])).toEqual({
    slots: 0,
    mean: null,
    energyGwh: null,
  });
  expect(cubeSummary([row(1, null, null)])).toEqual({
    slots: 1,
    mean: null,
    energyGwh: null,
  });
});

describe("London calendar and exact grids — synthetic fixtures", () => {
  it("uses 46 half-hours on the spring transition day", () => {
    const range = interval({ from: "2025-03-30", through: "2025-03-30" });
    expect((Date.parse(range.end) - Date.parse(range.start)) / 1_800_000).toBe(
      46,
    );
    expect(range.end).toBe("2025-03-30T23:00:00.000Z");
  });
  it("uses 50 half-hours on the autumn transition day", () => {
    const range = interval({ from: "2025-10-26", through: "2025-10-26" });
    expect((Date.parse(range.end) - Date.parse(range.start)) / 1_800_000).toBe(
      50,
    );
    expect(range.start).toBe("2025-10-25T23:00:00.000Z");
  });
  it("never fills a missing demand slot or an unknown metric", () => {
    const rows = [{ time: "2025-01-01T00:00:00Z", value: 20 }];
    const grid = halfHourGrid(
      rows,
      "2025-01-01T00:00:00Z",
      "2025-01-01T01:00:00Z",
      (r) => r.time,
    );
    expect(grid[0].row?.value).toBe(20);
    expect(grid[1].row).toBeNull();
    expect(number(null)).toBe("—");
    expect(number(0)).toBe("0");
  });
  it("keeps the next 48 UTC slots and missing forecast indices across DST", () => {
    const rows = [{ time: "2025-03-30T02:00:00Z", value: 200 }];
    const grid = forecastGrid(rows, "2025-03-30T00:16:00Z", (r) => r.time);
    expect(grid).toHaveLength(48);
    expect(grid[0].time).toBe("2025-03-30T00:30:00.000Z");
    expect(grid[2].row).toBeNull();
    expect(grid[3].row?.value).toBe(200);
    expect(londonDay("2025-07-01T23:30:00Z")).toBe("2025-07-02");
  });
  it("rejects a reversed or excessively large analysis period", () => {
    expect(() =>
      interval({ from: "2025-02-02", through: "2025-02-01" }),
    ).toThrow();
    expect(() =>
      interval({ from: "2024-01-01", through: "2026-01-01" }),
    ).toThrow();
  });
  it("computes weighted means on available observations including repeated London hours", () => {
    const rows = [
      {
        event_time_utc: "2025-10-26T00:00:00Z",
        demand_mw: 100,
        publish_time_utc: null,
        source: "synthetic-test",
      },
      {
        event_time_utc: "2025-10-26T01:00:00Z",
        demand_mw: 300,
        publish_time_utc: null,
        source: "synthetic-test",
      },
    ];
    expect(hourlyProfile(rows)[1]).toMatchObject({ mean: 200, count: 2 });
    expect(hourlyProfile(rows)[2].mean).toBeNull();
    expect(
      demandHeatmap(rows).find((c) => c.day === 6 && c.hour === 1),
    ).toMatchObject({ mean: 200, count: 2 });
  });
  it("escapes CSV formula strings and quotes while preserving numeric negatives", () => {
    const csv = csvText([
      { field: '=HYPERLINK("x")', value: -12, missing: null },
    ]);
    expect(csv).toContain(`"'=HYPERLINK(""x"")"`);
    expect(csv).toContain('"-12"');
    expect(csv).toContain('""');
  });
  it("sends only filters supported by the chosen cube level", () => {
    expect(cubeQuery("hour", "2025", "1", "2")).toBe("level=hour&limit=10000");
    expect(cubeQuery("year_month", "2025", "1", "2")).toContain(
      "year=2025&month=1",
    );
    expect(cubeQuery("year_month", "2025", "1", "2")).not.toContain("weekday");
  });
});
