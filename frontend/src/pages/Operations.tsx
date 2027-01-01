import {
  Activity,
  ArrowRight,
  CheckCheck,
  Database,
  Radio,
  ShieldCheck,
  Workflow,
  Zap,
} from "lucide-react";
import {
  DataState,
  External,
  Message,
  Metric,
  Panel,
  Status,
} from "../components/ui";
import { useData } from "../lib/query";
import { number, when } from "../lib/data";
import type { DailyQuality, Pipeline, Service } from "../types";

const serviceNames: Record<string, string> = {
  api_ready: "Data API",
  kafka_tcp: "Kafka",
  nifi_tcp: "Apache NiFi",
  minio_ready: "MinIO storage",
  airflow_web: "Airflow web",
  airflow_scheduler: "Airflow scheduler",
  mlflow_http: "MLflow",
  grafana_http: "Grafana",
  spark_streaming: "Spark Streaming",
};
const good = (state: string) =>
  ["healthy", "reachable", "success"].includes(state);
const tone = (state: string): "green" | "red" | "muted" | "amber" =>
  good(state)
    ? "green"
    : ["failed", "unhealthy", "unreachable"].includes(state)
      ? "red"
      : state === "running"
        ? "amber"
        : "muted";
export default function Operations({
  qualityView = false,
}: {
  qualityView?: boolean;
}) {
  const services = useData<{ data: Service[] }>("/services/status"),
    pipelines = useData<{ data: Pipeline[] }>("/pipelines/status"),
    quality = useData<{ data: DailyQuality[] }>("/quality");
  const summary = useData<{
    data: {
      observations: number;
      distinct_keys: number;
      first_observation_utc: string;
      last_observation_utc: string;
    };
  }>("/platform/summary");
  const samples = services.data?.data || [],
    runs = pipelines.data?.data || [],
    days = quality.data?.data || [];
  const accessible = samples.filter((s) => good(s.state)).length;
  const current = days[0],
    total = summary.data?.data;
  return (
    <>
      <div className="metrics-grid">
        <Metric
          accent
          label="Warehouse observations"
          value={number(total?.observations)}
          icon={<Database size={18} />}
          detail="ATL facts currently recorded"
        />
        <Metric
          label="Distinct business keys"
          value={number(total?.distinct_keys)}
          icon={<CheckCheck size={18} />}
          detail={
            total
              ? `${number(total.observations - total.distinct_keys)} duplicate keys detected`
              : "Read-only warehouse check"
          }
        />
        <Metric
          label="Latest day coverage"
          value={current ? number(current.coverage * 100, 1) : "—"}
          unit="%"
          icon={<ShieldCheck size={18} />}
          detail={
            current
              ? `${current.local_date} · ${current.observed_slots}/${current.expected_slots} slots`
              : "No daily coverage recorded"
          }
        />
        <Metric
          label="Available probe signals"
          value={samples.length ? String(accessible) : "—"}
          unit={samples.length ? `/ ${samples.length}` : ""}
          icon={<Activity size={18} />}
          detail="Recent network / reported health only"
        />
      </div>
      {!qualityView && (
        <Panel
          title="A connected data journey"
          eyebrow="PLATFORM COMPONENTS"
          action={
            <External href="http://127.0.0.1:13000/d/energy-services/energy-service-observations">
              Open Grafana
            </External>
          }
        >
          <div className="pipeline-flow">
            {[
              {
                service: "nifi_tcp",
                label: "Collect",
                title: "Apache NiFi",
                icon: <Radio />,
              },
              {
                service: "kafka_tcp",
                label: "Transport",
                title: "Kafka",
                icon: <Zap />,
              },
              {
                service: "spark_streaming",
                label: "Process",
                title: "Spark",
                icon: <Workflow />,
              },
              {
                service: "minio_ready",
                label: "Store",
                title: "MinIO",
                icon: <Database />,
              },
              {
                service: "api_ready",
                label: "Serve",
                title: "FastAPI",
                icon: <Activity />,
              },
            ].map((step, i) => {
              const probe = samples.find((s) => s.service === step.service);
              return (
                <div className="flow-group" key={step.service}>
                  <div className="flow-step">
                    <span className="flow-icon">{step.icon}</span>
                    <span className="eyebrow">{step.label}</span>
                    <strong>{step.title}</strong>
                    <Status tone={tone(probe?.state || "unknown")}>
                      {probe?.state || "unknown"}
                    </Status>
                  </div>
                  {i < 4 && <ArrowRight className="flow-arrow" size={18} />}
                </div>
              );
            })}
          </div>
          <p className="panel-note">
            This diagram shows observed probe states, not end-to-end delivery. A
            reachable NiFi or Kafka port does not prove a running data flow.
            Spark has no configured process health probe.
          </p>
        </Panel>
      )}
      <div className={qualityView ? "" : "operations-grid"}>
        <Panel
          title="Every observed day, accounted for"
          eyebrow="DATA COMPLETENESS"
          action={<span className="subtle-label">Latest 31 London days</span>}
        >
          <DataState
            pending={quality.isPending}
            error={quality.error}
            empty={!days.length}
          >
            <div className="coverage-calendar">
              {[...days].reverse().map((day) => (
                <div
                  className={`day-cell ${day.coverage < 0.9 ? "day-partial" : ""}`}
                  key={day.local_date}
                  title={`${day.local_date}: ${day.observed_slots}/${day.expected_slots} slots`}
                >
                  <span>{day.local_date.slice(5)}</span>
                  <strong>
                    {number(day.coverage * 100)}
                    <small>%</small>
                  </strong>
                  <div className="coverage-track">
                    <span
                      style={{ width: `${Math.min(100, day.coverage * 100)}%` }}
                    />
                  </div>
                  <small>
                    {day.observed_slots}/{day.expected_slots}
                  </small>
                </div>
              ))}
            </div>
            <p className="panel-note">
              Expected slots follow Europe/London calendar days, including 46 or
              50 half-hours at daylight-saving transitions. The current day can
              be incomplete.
            </p>
          </DataState>
        </Panel>
        {!qualityView && (
          <Panel title="Service observations" eyebrow="RECORDED PROBES">
            <DataState
              pending={services.isPending}
              error={services.error}
              empty={!samples.length}
            >
              <div className="service-list">
                {samples.map((s) => (
                  <div className="service-row" key={s.service}>
                    <div>
                      <strong>{serviceNames[s.service] || s.service}</strong>
                      <small>
                        {s.probe_type === "tcp"
                          ? "TCP reachability only"
                          : s.probe_type === "unsupported"
                            ? "Not instrumented"
                            : `${s.probe_type} probe`}{" "}
                        ·{" "}
                        {s.age_seconds == null
                          ? "no sample"
                          : `${number(s.age_seconds)}s ago`}
                      </small>
                    </div>
                    <Status tone={tone(s.state)}>{s.state}</Status>
                  </div>
                ))}
              </div>
            </DataState>
          </Panel>
        )}
      </div>
      {qualityView && (
        <Message>
          Missing observations remain missing. The coverage calendar describes
          source availability; it does not certify every unusual demand value or
          imply that the source publishes without delay.
        </Message>
      )}
      <Panel
        title="The execution ledger"
        eyebrow="RECORDED PIPELINE RUNS"
        action={<External href="http://127.0.0.1:18080">Open Airflow</External>}
      >
        <DataState
          pending={pipelines.isPending}
          error={pipelines.error}
          empty={!runs.length}
          message="No pipeline execution has been recorded."
        >
          <div className="table-scroll">
            <table>
              <thead>
                <tr>
                  <th>Pipeline</th>
                  <th>Started · London</th>
                  <th>Duration</th>
                  <th>Rows</th>
                  <th>Status</th>
                  <th>Run reference</th>
                </tr>
              </thead>
              <tbody>
                {runs.map((run) => (
                  <tr key={run.run_id}>
                    <td>
                      <strong>{run.pipeline.replaceAll("_", " ")}</strong>
                      {run.error_type && (
                        <small className="error-text">{run.error_type}</small>
                      )}
                    </td>
                    <td>{when(run.started_at_utc, true)}</td>
                    <td>
                      {run.ended_at_utc
                        ? `${number((Date.parse(run.ended_at_utc) - Date.parse(run.started_at_utc)) / 1000)}s`
                        : "In progress"}
                    </td>
                    <td className="number">{number(run.row_count)}</td>
                    <td>
                      <Status tone={tone(run.status)}>{run.status}</Status>
                    </td>
                    <td>
                      <code className="run-reference" title={run.run_id}>
                        {run.run_id}
                      </code>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <p className="panel-note">
            Latest {runs.length} recorded runs. Historical failures remain
            visible. An active row is not a guarantee that its process is still
            running.
          </p>
        </DataState>
      </Panel>
    </>
  );
}
