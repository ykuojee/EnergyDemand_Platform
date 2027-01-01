import type { ReactNode } from "react";
import {
  AlertCircle,
  ArrowUpRight,
  ArrowDownRight,
  Database,
  Download,
  LoaderCircle,
  Info,
  ExternalLink,
} from "lucide-react";
import { number, when } from "../lib/data";

export function Status({
  children,
  tone = "muted",
}: {
  children: ReactNode;
  tone?: "green" | "amber" | "red" | "muted";
}) {
  return (
    <span className={`status status-${tone}`}>
      <span className="status-dot" />
      {children}
    </span>
  );
}
export function Panel({
  title,
  eyebrow,
  children,
  action,
  className = "",
}: {
  title: string;
  eyebrow?: string;
  children: ReactNode;
  action?: ReactNode;
  className?: string;
}) {
  return (
    <section className={`panel ${className}`}>
      <div className="panel-head">
        <div>
          {eyebrow && <p className="eyebrow">{eyebrow}</p>}
          <h2>{title}</h2>
        </div>
        {action}
      </div>
      {children}
    </section>
  );
}
export function Metric({
  label,
  value,
  unit,
  detail,
  icon,
  accent,
  delta,
}: {
  label: string;
  value: string;
  unit?: string;
  detail: ReactNode;
  icon?: ReactNode;
  accent?: boolean;
  delta?: number | null;
}) {
  return (
    <article className={`metric ${accent ? "metric-accent" : ""}`}>
      <div className="metric-label">
        {label}
        <span>{icon}</span>
      </div>
      <div className="metric-value">
        {value}
        <small>{unit}</small>
      </div>
      <div className="metric-bottom">
        {delta != null && (
          <span className="metric-delta">
            {delta >= 0 ? (
              <ArrowUpRight size={14} />
            ) : (
              <ArrowDownRight size={14} />
            )}
            {number(Math.abs(delta), 1)}% vs 24h ago
          </span>
        )}
        <span>{detail}</span>
      </div>
    </article>
  );
}
export function Message({
  children,
  tone = "info",
}: {
  children: ReactNode;
  tone?: "info" | "warning" | "error";
}) {
  return (
    <div
      className={`message message-${tone}`}
      role={tone === "error" ? "alert" : undefined}
    >
      {tone === "info" ? <Info size={17} /> : <AlertCircle size={17} />}
      <div>{children}</div>
    </div>
  );
}
export function DataState({
  pending,
  error,
  empty,
  children,
  message = "No observations for this period.",
}: {
  pending?: boolean;
  error?: Error | null;
  empty?: boolean;
  children: ReactNode;
  message?: string;
}) {
  if (pending)
    return (
      <div className="data-state" role="status">
        <LoaderCircle className="spin" size={25} />
        <strong>Loading verified data</strong>
        <span>Reading the local data service…</span>
      </div>
    );
  if (error)
    return (
      <div className="data-state error-state" role="alert">
        <AlertCircle size={25} />
        <strong>Data temporarily unavailable</strong>
        <span>{error.message}</span>
        <span>Use Refresh to try again. No values have been substituted.</span>
      </div>
    );
  if (empty)
    return (
      <div className="data-state">
        <Database size={27} />
        <strong>{message}</strong>
        <span>Only recorded data is displayed.</span>
      </div>
    );
  return children;
}
export function ExportButton({
  onClick,
  disabled,
}: {
  onClick: () => void;
  disabled?: boolean;
}) {
  return (
    <button
      className="button button-quiet"
      onClick={onClick}
      disabled={disabled}
    >
      <Download size={15} />
      Export CSV
    </button>
  );
}
export function External({
  href,
  children,
}: {
  href: string;
  children: ReactNode;
}) {
  return (
    <a className="text-link" href={href} target="_blank" rel="noreferrer">
      {children}
      <ExternalLink size={14} />
    </a>
  );
}
export function PageIntro({
  label,
  title,
  children,
  aside,
}: {
  label: string;
  title: string;
  children: ReactNode;
  aside?: ReactNode;
}) {
  return (
    <div className="page-intro">
      <div>
        <p className="eyebrow">{label}</p>
        <h1>{title}</h1>
        <p>{children}</p>
      </div>
      {aside}
    </div>
  );
}
export function ObservationTable({
  rows,
}: {
  rows: {
    event_time_utc: string;
    demand_mw: number;
    publish_time_utc?: string | null;
  }[];
}) {
  return (
    <div className="table-scroll">
      <table>
        <thead>
          <tr>
            <th>Measured · London</th>
            <th>Demand · MW</th>
            <th>Published · London</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={row.event_time_utc}>
              <td>{when(row.event_time_utc)}</td>
              <td className="number">{number(row.demand_mw, 1)}</td>
              <td>{when(row.publish_time_utc)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
