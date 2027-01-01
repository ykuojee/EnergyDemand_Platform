import { lazy, Suspense, useEffect, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import {
  Activity,
  ArrowUpRight,
  BarChart3,
  BookOpen,
  ChevronRight,
  Database,
  LayoutDashboard,
  Layers3,
  Menu,
  RefreshCw,
  ShieldCheck,
  Sparkles,
  X,
  Zap,
  CalendarDays,
} from "lucide-react";
import { AutoRefresh } from "./lib/query";
import { getJson } from "./lib/api";
import { addDays, londonDay, when } from "./lib/data";
import { DataState, Message, PageIntro, Status } from "./components/ui";
import type { Latest, Range } from "./types";

const Overview = lazy(() => import("./pages/Overview"));
const Forecasting = lazy(() => import("./pages/Forecasting"));
const Cube = lazy(() => import("./pages/Cube"));
const Catalog = lazy(() => import("./pages/Catalog"));
const Operations = lazy(() => import("./pages/Operations"));

const NAV = [
  {
    id: "overview",
    label: "Overview",
    icon: LayoutDashboard,
    title: "Energy demand, in perspective.",
    description:
      "A connected view of Great Britain’s electricity demand. Real observations, with the context to interpret them.",
  },
  {
    id: "forecasting",
    label: "Forecasting",
    icon: Sparkles,
    title: "A measured look ahead.",
    description:
      "Explore published estimates, their coverage and their performance against arriving observations.",
  },
  {
    id: "analytics",
    label: "Demand analytics",
    icon: BarChart3,
    title: "Find the patterns in the load.",
    description:
      "Explore historical demand, daily rhythms and weekly patterns across your selected period.",
  },
  {
    id: "cube",
    label: "Decision cube",
    icon: Layers3,
    title: "Explore demand from every angle.",
    description:
      "Compare time groups using thirteen aggregation levels and verified warehouse measures.",
  },
  {
    id: "quality",
    label: "Data quality",
    icon: ShieldCheck,
    title: "Trust starts with visibility.",
    description:
      "Understand observation coverage, missing intervals and the recorded processing history.",
  },
  {
    id: "pipelines",
    label: "Platform monitoring",
    icon: Activity,
    title: "Follow the data journey.",
    description:
      "Inspect recorded service signals, pipeline runs and the freshness of your data platform.",
  },
  {
    id: "catalog",
    label: "Data catalog",
    icon: BookOpen,
    title: "The context behind the numbers.",
    description:
      "Explore documented datasets, field definitions and the declared lineage of the platform.",
  },
];
function route() {
  const id = window.location.hash.replace(/^#\/?/, "");
  return NAV.some((n) => n.id === id) ? id : "overview";
}

export default function App() {
  const client = useQueryClient();
  const [page, setPage] = useState(route),
    [auto, setAuto] = useState(true),
    [mobileNav, setMobileNav] = useState(false);
  const [range, setRange] = useState<Range | null>(null),
    [preset, setPreset] = useState("7D");
  useEffect(() => {
    if (!mobileNav) return;
    const close = (event: KeyboardEvent) => {
      if (event.key === "Escape") setMobileNav(false);
    };
    window.addEventListener("keydown", close);
    return () => window.removeEventListener("keydown", close);
  }, [mobileNav]);
  const latest = useQuery<Latest, Error>({
    queryKey: ["/demand/latest"],
    queryFn: ({ signal }) => getJson("/demand/latest", signal),
    refetchInterval: auto ? 30_000 : false,
  });
  useEffect(() => {
    const change = () => {
      setPage(route());
      setMobileNav(false);
      window.scrollTo({ top: 0 });
    };
    window.addEventListener("hashchange", change);
    return () => window.removeEventListener("hashchange", change);
  }, []);
  useEffect(() => {
    if (latest.isSuccess && range == null) {
      const through = londonDay(
        latest.data.data?.event_time_utc || latest.data.as_of_utc,
      );
      setRange({ from: addDays(through, -6), through });
    }
  }, [latest.isSuccess, latest.data, range]);
  const current = NAV.find((n) => n.id === page)!;
  const periodView = page === "overview" || page === "analytics";
  const selectedRange = range || {
    from: londonDay(new Date().toISOString()),
    through: londonDay(new Date().toISOString()),
  };
  const choosePreset = (value: string, days: number) => {
    const through = londonDay(
      latest.data?.data?.event_time_utc ||
        latest.data?.as_of_utc ||
        new Date().toISOString(),
    );
    setRange({ from: addDays(through, 1 - days), through });
    setPreset(value);
  };
  return (
    <AutoRefresh.Provider value={auto}>
      <div className="app-shell">
        <a
          className="skip-link"
          href="#main-content"
          onClick={(e) => {
            e.preventDefault();
            document.getElementById("main-content")?.focus();
          }}
        >
          Skip to content
        </a>
        {mobileNav && (
          <button
            className="nav-scrim"
            aria-label="Close navigation"
            onClick={() => setMobileNav(false)}
          />
        )}
        <aside
          className={`sidebar ${mobileNav ? "sidebar-open" : ""}`}
          aria-label="Main navigation"
        >
          <a className="brand" href="#/overview">
            <span className="brand-mark">
              <Zap size={25} fill="currentColor" />
            </span>
            <div>
              <strong>gridline</strong>
              <small>ENERGY INTELLIGENCE</small>
            </div>
          </a>
          <button
            className="mobile-close icon-button"
            aria-label="Close navigation"
            onClick={() => setMobileNav(false)}
          >
            <X size={20} />
          </button>
          <div className="workspace-label">
            <span>WORKSPACE</span>
            <span className="workspace-country">GB</span>
          </div>
          <nav>
            {NAV.slice(0, 4).map((n) => (
              <a
                href={`#/${n.id}`}
                key={n.id}
                className={page === n.id ? "nav-item active" : "nav-item"}
                aria-current={page === n.id ? "page" : undefined}
              >
                <n.icon size={19} strokeWidth={1.65} />
                <span>{n.label}</span>
                {page === n.id && <span className="nav-active-mark" />}
              </a>
            ))}
            <div className="nav-section-label">DATA & OPERATIONS</div>
            {NAV.slice(4).map((n) => (
              <a
                href={`#/${n.id}`}
                key={n.id}
                className={page === n.id ? "nav-item active" : "nav-item"}
                aria-current={page === n.id ? "page" : undefined}
              >
                <n.icon size={19} strokeWidth={1.65} />
                <span>{n.label}</span>
                {page === n.id && <span className="nav-active-mark" />}
              </a>
            ))}
          </nav>
          <div className="sidebar-bottom">
            <a
              className="source-badge"
              href="https://data.elexon.co.uk/bmrs/api/v1/demand/actual/total"
              target="_blank"
              rel="noreferrer"
            >
              <span className="source-logo">
                <Database size={17} />
              </span>
              <div>
                <strong>Elexon BMRS</strong>
                <small>Real source observations</small>
              </div>
              <ArrowUpRight size={15} />
            </a>
            <a
              className="sidebar-resource"
              href="http://127.0.0.1:13000"
              target="_blank"
              rel="noreferrer"
            >
              Grafana monitoring
              <ArrowUpRight size={14} />
            </a>
            <a
              className="sidebar-resource"
              href="http://127.0.0.1:15001"
              target="_blank"
              rel="noreferrer"
            >
              MLflow experiments
              <ArrowUpRight size={14} />
            </a>
            <div className="academic-label">
              Energy Demand Forecasting Platform
              <br />
              Processus décisionnel Big Data
            </div>
          </div>
        </aside>
        <div className="workspace">
          <header className="topbar">
            <div className="topbar-location">
              <button
                className="icon-button mobile-menu"
                aria-label="Open navigation"
                aria-expanded={mobileNav}
                onClick={() => setMobileNav(true)}
              >
                <Menu size={21} />
              </button>
              <span>Workspace</span>
              <ChevronRight size={14} />
              <strong>{current.label}</strong>
            </div>
            <div className="topbar-actions">
              <label className="refresh-toggle">
                <input
                  type="checkbox"
                  checked={auto}
                  onChange={(e) => setAuto(e.target.checked)}
                />
                <span />
                Auto refresh <small>30s</small>
              </label>
              <a
                className="api-link"
                href="http://127.0.0.1:18081/docs"
                target="_blank"
                rel="noreferrer"
              >
                API docs
                <ArrowUpRight size={14} />
              </a>
              <span
                className="workspace-avatar"
                title="Great Britain electricity workspace"
              >
                GB
              </span>
            </div>
          </header>
          <main id="main-content" tabIndex={-1}>
            <PageIntro
              label="GB ENERGY OBSERVATORY"
              title={current.title}
              aside={
                <button
                  className="button refresh-button"
                  disabled={latest.isFetching}
                  onClick={() => client.invalidateQueries()}
                >
                  <RefreshCw
                    size={15}
                    className={latest.isFetching ? "spin" : ""}
                  />
                  Refresh data
                </button>
              }
            >
              {current.description}
            </PageIntro>
            <div className="context-strip">
              <div>
                <Status
                  tone={
                    latest.error ? "red" : latest.isSuccess ? "green" : "muted"
                  }
                >
                  {latest.error
                    ? "API unavailable"
                    : latest.isSuccess
                      ? "Connected to data service"
                      : "Connecting"}
                </Status>
                <span className="context-divider" />
                <span>
                  Great Britain <span className="context-dot">·</span> Elexon
                  ATL <span className="context-dot">·</span> Europe/London
                </span>
              </div>
              <span>
                Last response{" "}
                {latest.data
                  ? when(latest.data.as_of_utc, true)
                  : "not available"}
              </span>
            </div>
            {latest.error && (
              <Message tone="error">
                The data service could not refresh: {latest.error.message}. Any
                previously loaded data retains its original timestamps.
              </Message>
            )}
            {latest.data?.stale && periodView && (
              <Message tone="warning">
                The latest source observation is delayed. Measured{" "}
                {when(latest.data.data?.event_time_utc)}; published{" "}
                {when(latest.data.data?.publish_time_utc)}. This is source data
                timing, not a live grid measurement.
              </Message>
            )}
            {periodView && (
              <div className="period-toolbar">
                <div className="period-caption">
                  <CalendarDays size={17} />
                  <div>
                    <strong>Analysis period</strong>
                    <span>London calendar days, inclusive</span>
                  </div>
                </div>
                <div className="period-options">
                  <div
                    className="segmented"
                    aria-label="Analysis period presets"
                  >
                    {[
                      ["7D", 7],
                      ["30D", 30],
                      ["1Y", 365],
                    ].map(([label, days]) => (
                      <button
                        key={label}
                        className={preset === label ? "selected" : ""}
                        aria-pressed={preset === label}
                        onClick={() =>
                          choosePreset(String(label), Number(days))
                        }
                      >
                        {label}
                      </button>
                    ))}
                  </div>
                  <div className="date-range">
                    <input
                      type="date"
                      aria-label="Analysis start date"
                      value={selectedRange.from}
                      onChange={(e) => {
                        setRange({ ...selectedRange, from: e.target.value });
                        setPreset("custom");
                      }}
                    />
                    <span>—</span>
                    <input
                      type="date"
                      aria-label="Analysis end date"
                      value={selectedRange.through}
                      onChange={(e) => {
                        setRange({ ...selectedRange, through: e.target.value });
                        setPreset("custom");
                      }}
                    />
                  </div>
                </div>
              </div>
            )}
            <Suspense fallback={<DataState pending>{null}</DataState>}>
              {(page === "overview" || page === "analytics") && (
                <Overview
                  range={selectedRange}
                  latest={latest.data}
                  analytics={page === "analytics"}
                />
              )}
              {page === "forecasting" && <Forecasting />}
              {page === "cube" && <Cube />}
              {page === "quality" && <Operations qualityView />}
              {page === "pipelines" && <Operations />}
              {page === "catalog" && <Catalog />}
            </Suspense>
            <footer className="app-footer">
              <span>
                <span className="footer-mark">
                  <Zap size={13} />
                </span>
                Gridline · Energy Demand Forecasting Platform
              </span>
              <span>Real observations. Traceable estimates.</span>
            </footer>
          </main>
        </div>
      </div>
    </AutoRefresh.Provider>
  );
}
