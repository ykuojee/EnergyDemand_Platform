export interface Demand {
  event_time_utc: string;
  publish_time_utc: string | null;
  demand_mw: number;
  source: string;
}
export interface Latest {
  data: Demand | null;
  as_of_utc: string;
  freshness_seconds?: number;
  stale?: boolean;
}
export interface Kpis {
  observed_slots: number;
  expected_slots: number;
  mean_mw: number | null;
  min_mw: number | null;
  max_mw: number | null;
  energy_mwh: number | null;
  peak_time_utc: string | null;
  coverage: number;
}
export interface History {
  data: Demand[];
  has_more: boolean;
}
export interface ForecastPoint {
  target_time_utc: string;
  predicted_mw: number;
  horizon_steps: number;
}
export interface ForecastRun {
  model_version: string;
  forecast_origin_utc: string;
  generated_at_utc: string;
  feature_set: string;
  expected_slots: number;
  published_slots: number;
  source_sha256: string;
}
export interface Forecast {
  data: ForecastPoint[];
  run: ForecastRun | null;
  expired?: boolean;
}
export interface Score {
  model_version: string;
  forecast_origin_utc: string;
  published_slots: number;
  scored_slots: number;
  mae_mw: number | null;
  rmse_mw: number | null;
  baseline_48h_mae_mw: number | null;
  baseline_weekly_mae_mw: number | null;
  baseline_48h_slots: number;
  baseline_weekly_slots: number;
  last_evaluated_at_utc: string | null;
}
export interface Evaluation {
  data: Score | null;
  points: {
    target_time_utc: string;
    predicted_mw: number;
    actual_mw: number;
  }[];
}
export interface InputIssue {
  lag_hours: number;
  required_time_utc: string;
  reason: string;
}
export interface Diagnosis {
  data: null | {
    forecast_origin_utc: string;
    eligible_slots: number;
    expected_slots: number;
    targets: {
      target_time_utc: string;
      eligible: boolean;
      issues: InputIssue[];
    }[];
    reason_counts: Record<string, number>;
  };
}
export interface DailyQuality {
  local_date: string;
  observed_slots: number;
  expected_slots: number;
  coverage: number;
}
export interface Pipeline {
  run_id: string;
  pipeline: string;
  started_at_utc: string;
  ended_at_utc: string | null;
  status: "running" | "success" | "failed";
  row_count: number | null;
  error_type: string | null;
}
export interface Service {
  service: string;
  state: string;
  reported_state: string;
  probe_type: string;
  observed_at_utc: string | null;
  age_seconds: number | null;
  detail: string;
}
export interface Asset {
  id: string;
  name: string;
  layer: string;
  technology: string;
  location: string;
  grain: string;
  description: string;
  update: string;
  inputs: { asset: string; relation: string }[];
  fields: { name: string; type: string; meaning: string; unit?: string }[];
}
export interface CubeRow {
  cube_level: string;
  year: number | null;
  month: number | null;
  local_date: string | null;
  weekday: number | null;
  local_hour: number | null;
  observed_slots: number;
  sum_demand_mw: number | null;
  mean_mw: number | null;
  min_mw: number | null;
  max_mw: number | null;
  observed_energy_mwh: number | null;
}
export interface Range {
  from: string;
  through: string;
}
