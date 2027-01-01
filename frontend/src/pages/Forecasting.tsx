import { useMemo, useState } from "react";
import { Clock3, ScanLine, Sparkles, Target, ChevronDown } from "lucide-react";
import { DemandChart } from "../components/charts";
import {
  DataState,
  ExportButton,
  Message,
  Metric,
  Panel,
  Status,
} from "../components/ui";
import { useData } from "../lib/query";
import { downloadCsv, forecastGrid, number, percent, when } from "../lib/data";
import type { Diagnosis, Evaluation, Forecast } from "../types";

export default function Forecasting() {
  const forecast = useData<Forecast>("/forecasts/latest"),
    evaluation = useData<Evaluation>("/forecasts/evaluation");
  const [showDiagnosis, setShowDiagnosis] = useState(false);
  const diagnosis = useData<Diagnosis>(
    "/forecasts/input-coverage",
    showDiagnosis,
  );
  const run = forecast.data?.run,
    points = forecast.data?.data || [],
    score = evaluation.data?.data;
  const chart = useMemo(
    () =>
      run
        ? forecastGrid(
            points,
            run.forecast_origin_utc,
            (p) => p.target_time_utc,
          ).map((p) => ({
            time: p.time,
            forecast: p.row?.predicted_mw ?? null,
          }))
        : [],
    [run, points],
  );
  const paired = useMemo(
    () =>
      score
        ? forecastGrid(
            evaluation.data?.points || [],
            score.forecast_origin_utc,
            (p) => p.target_time_utc,
          ).map((p) => ({
            time: p.time,
            forecast: p.row?.predicted_mw ?? null,
            actual: p.row?.actual_mw ?? null,
          }))
        : [],
    [score, evaluation.data],
  );
  const mean = points.length
    ? points.reduce((sum, p) => sum + p.predicted_mw, 0) / points.length
    : null;
  const peak = points.length
    ? Math.max(...points.map((p) => p.predicted_mw))
    : null;
  const issues =
    diagnosis.data?.data?.targets.flatMap((target) =>
      target.issues.map((issue) => ({
        target: target.target_time_utc,
        ...issue,
      })),
    ) || [];
  const reasons: Record<string, string> = {
    missing_observation: "Observation missing",
    unknown_publication_time: "Publication time unknown",
    published_after_cutoff: "Published after availability cutoff",
  };
  return (
    <>
      <div className="section-banner forecast-banner">
        <Sparkles size={22} />
        <div>
          <strong>Looking ahead, with the evidence in view.</strong>
          <p>
            Experimental model estimates for the next 48 half-hours. Coverage
            and issue time stay visible.
          </p>
        </div>
        <Status tone="amber">Experimental model</Status>
      </div>
      <div className="metrics-grid">
        <Metric
          accent
          label="Available estimates"
          value={run ? String(points.length) : "—"}
          unit="/ 48"
          icon={<ScanLine size={18} />}
          detail={
            run
              ? `${percent(points.length / 48)} of the expected horizon`
              : "No published forecast"
          }
        />
        <Metric
          label="Mean estimate"
          value={number(mean == null ? null : mean / 1000, 2)}
          unit="GW"
          icon={<Sparkles size={18} />}
          detail="Available estimates only"
        />
        <Metric
          label="Peak estimate"
          value={number(peak == null ? null : peak / 1000, 2)}
          unit="GW"
          icon={<Target size={18} />}
          detail="Available estimates only"
        />
        <Metric
          label="Forecast horizon"
          value={run ? "24" : "—"}
          unit="hours"
          icon={<Clock3 size={18} />}
          detail={
            run
              ? `Issued ${when(run.forecast_origin_utc, true)}`
              : "Awaiting publication"
          }
        />
      </div>
      <Panel
        title="Tomorrow’s demand, one half-hour at a time"
        eyebrow="EXPERIMENTAL FORECAST"
        action={
          <ExportButton
            disabled={!points.length}
            onClick={() => downloadCsv(points, "experimental-forecast.csv")}
          />
        }
      >
        <DataState
          pending={forecast.isPending}
          error={forecast.error}
          empty={!points.length}
          message="No experimental forecast has been published."
        >
          <div className="chart-context">
            <div className="legend">
              <span className="legend-dot orange" />
              Model estimate · MW
            </div>
            <Status tone={forecast.data?.expired ? "red" : "amber"}>
              {forecast.data?.expired
                ? "Horizon expired"
                : `${points.length} / 48 slots published`}
            </Status>
          </div>
          {forecast.data?.expired && (
            <Message tone="error">
              This published horizon has expired. The dashboard does not
              generate forecasts on refresh.
            </Message>
          )}
          <DemandChart data={chart} forecast height={325} />
          <div className="chart-foot">
            <span>Gaps indicate insufficient inputs</span>
            <span>No calibrated prediction intervals</span>
          </div>
          <div className="model-strip">
            <div>
              <span>Feature profile</span>
              <strong>{run?.feature_set}</strong>
            </div>
            <div>
              <span>Issued · London</span>
              <strong>{when(run?.forecast_origin_utc)}</strong>
            </div>
            <div>
              <span>MLflow model</span>
              <strong className="mono model-id" title={run?.model_version}>
                {run?.model_version}
              </strong>
            </div>
          </div>
        </DataState>
      </Panel>
      <Panel
        title="How close were the predictions?"
        eyebrow="PROSPECTIVE EVALUATION"
        action={
          score && (
            <Status tone="muted">
              {score.scored_slots} matched{" "}
              {score.scored_slots === 1 ? "actual" : "actuals"}
            </Status>
          )
        }
      >
        <DataState
          pending={evaluation.isPending}
          error={evaluation.error}
          empty={!score || !score.scored_slots}
          message="Waiting for eligible actual observations."
        >
          <div className="evaluation-layout">
            <div>
              <div className="score-value">
                {number(score?.mae_mw, 1)}
                <span>MW</span>
              </div>
              <p className="score-label">Mean absolute error</p>
              <dl className="score-details">
                <div>
                  <dt>RMSE</dt>
                  <dd>{number(score?.rmse_mw, 1)} MW</dd>
                </div>
                <div>
                  <dt>Scored / published</dt>
                  <dd>
                    {score?.scored_slots} / {score?.published_slots}
                  </dd>
                </div>
                <div>
                  <dt>48h baseline MAE</dt>
                  <dd>
                    {number(score?.baseline_48h_mae_mw, 1)} MW{" "}
                    <small>({score?.baseline_48h_slots} matched)</small>
                  </dd>
                </div>
                <div>
                  <dt>Weekly baseline MAE</dt>
                  <dd>
                    {number(score?.baseline_weekly_mae_mw, 1)} MW{" "}
                    <small>({score?.baseline_weekly_slots} matched)</small>
                  </dd>
                </div>
              </dl>
            </div>
            <div>
              <div className="legend">
                <span className="legend-dot green" />
                Observed
                <span className="legend-dot orange" />
                Predicted
              </div>
              <DemandChart data={paired} evaluation height={230} />
            </div>
          </div>
          <p className="panel-note">
            Evaluated issue: {when(score?.forecast_origin_utc)}. This can differ
            from the latest forecast above. First eligible actuals are frozen;
            scores describe this matched sample, not guaranteed future
            performance.
          </p>
        </DataState>
      </Panel>
      <section className="panel diagnostic-panel">
        <button
          className="diagnostic-toggle"
          aria-expanded={showDiagnosis}
          onClick={() => setShowDiagnosis((v) => !v)}
        >
          <div>
            <span className="eyebrow">EXPLAINABILITY</span>
            <h2>Why are some forecast slots missing?</h2>
          </div>
          <ChevronDown size={20} className={showDiagnosis ? "rotated" : ""} />
        </button>
        {showDiagnosis && (
          <div className="diagnostic-body">
            <DataState
              pending={diagnosis.isPending}
              error={diagnosis.error}
              empty={!diagnosis.data?.data}
              message="No published model contract is available."
            >
              <Message>
                This is a current warehouse recheck at{" "}
                {when(diagnosis.data?.data?.forecast_origin_utc)}. It does not
                reconstruct an earlier publication or generate predictions.
              </Message>
              <div className="diagnostic-summary">
                <strong>{diagnosis.data?.data?.eligible_slots} / 48</strong>
                <span>eligible for a new issue at the check time</span>
              </div>
              {issues.length ? (
                <div className="table-scroll diagnostic-table">
                  <table>
                    <thead>
                      <tr>
                        <th>Target · London</th>
                        <th>Required observation · London</th>
                        <th>Exact lag</th>
                        <th>Exclusion reason</th>
                      </tr>
                    </thead>
                    <tbody>
                      {issues.map((issue) => (
                        <tr key={issue.target + issue.lag_hours}>
                          <td>{when(issue.target, true)}</td>
                          <td>{when(issue.required_time_utc, true)}</td>
                          <td>{issue.lag_hours} hours</td>
                          <td>
                            <Status tone="amber">
                              {reasons[issue.reason] || issue.reason}
                            </Status>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : (
                <Message>All required inputs are currently available.</Message>
              )}
              <p className="panel-note">
                A target can lack more than one input. Observations are never
                interpolated, replaced by neighbours or fabricated.
              </p>
            </DataState>
          </div>
        )}
      </section>
    </>
  );
}
