/** All responses in this test are synthetic, offline fixtures. */
import { act, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { beforeEach, expect, it, vi } from "vitest";
import App from "../App";
import Forecasting from "../pages/Forecasting";
import { DataState } from "../components/ui";

vi.mock("../components/charts", () => ({
  DemandChart: () => <div aria-label="Test chart" />,
  ProfileChart: () => <div />,
  Heatmap: () => <div />,
}));
const fixture = (url: string) => {
  if (url.includes("/demand/latest"))
    return {
      data: {
        event_time_utc: "2025-01-07T12:00:00Z",
        publish_time_utc: "2025-01-07T14:00:00Z",
        demand_mw: 32123,
        source: "synthetic-test",
      },
      as_of_utc: "2025-01-07T14:15:00Z",
      stale: true,
      freshness_seconds: 8100,
    };
  if (url.includes("/kpis"))
    return {
      observed_slots: 1,
      expected_slots: 336,
      mean_mw: 32123,
      min_mw: 32123,
      max_mw: 32123,
      energy_mwh: 16061.5,
      peak_time_utc: "2025-01-07T12:00:00Z",
      coverage: 1 / 336,
    };
  if (url.includes("/demand/history"))
    return {
      data: [
        {
          event_time_utc: "2025-01-07T12:00:00Z",
          publish_time_utc: null,
          demand_mw: 32123,
          source: "synthetic-test",
        },
      ],
      has_more: false,
    };
  if (url.includes("/forecasts/latest")) return { data: [], run: null };
  if (url.includes("/forecasts/evaluation")) return { data: null, points: [] };
  if (url.includes("/catalog"))
    return {
      assets: [
        {
          id: "test",
          name: "Synthetic catalog fixture",
          layer: "Source",
          technology: "Test",
          location: "test-only",
          grain: "test observation",
          description: "Offline fixture",
          update: "test only",
          inputs: [],
          fields: [],
        },
      ],
    };
  if (url.includes("/platform/summary"))
    return { data: { observations: 0, distinct_keys: 0 } };
  return { data: [] };
};
function mount(component = <App />) {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false, gcTime: 0 } },
  });
  return render(
    <QueryClientProvider client={client}>{component}</QueryClientProvider>,
  );
}
beforeEach(() => {
  window.location.hash = "#/overview";
  vi.stubGlobal(
    "fetch",
    vi.fn(
      async (url: string) =>
        new Response(JSON.stringify(fixture(url)), {
          headers: { "Content-Type": "application/json" },
        }),
    ),
  );
});
it("shows real-source timing warnings and navigates all seven routes", async () => {
  mount();
  expect(
    await screen.findByText(/The latest source observation is delayed/),
  ).toBeInTheDocument();
  expect(await screen.findByText("32.12")).toBeInTheDocument();
  for (const [path, title] of [
    ["forecasting", "A measured look ahead."],
    ["analytics", "Find the patterns in the load."],
    ["cube", "Explore demand from every angle."],
    ["quality", "Trust starts with visibility."],
    ["pipelines", "Follow the data journey."],
    ["catalog", "The context behind the numbers."],
  ]) {
    await act(async () => {
      window.location.hash = `#/${path}`;
      window.dispatchEvent(new HashChangeEvent("hashchange"));
    });
    expect(
      await screen.findByRole("heading", { name: title }),
    ).toBeInTheDocument();
  }
  expect(
    await screen.findByRole("heading", { name: "Synthetic catalog fixture" }),
  ).toBeInTheDocument();
});
it("never presents missing forecasts or scores as zero error", async () => {
  mount(<Forecasting />);
  expect(
    await screen.findByText("No experimental forecast has been published."),
  ).toBeInTheDocument();
  expect(
    await screen.findByText("Waiting for eligible actual observations."),
  ).toBeInTheDocument();
  expect(screen.queryByText("0.0")).not.toBeInTheDocument();
});
it("catalog search gives an explicit empty state", async () => {
  window.location.hash = "#/catalog";
  mount();
  const search = await screen.findByRole("textbox", { name: "Search catalog" });
  await userEvent.type(search, "not-an-asset");
  expect(
    await screen.findByText("No resources match this search."),
  ).toBeInTheDocument();
});
it("displays an API failure with retry guidance, not synthetic records", () => {
  mount(
    <DataState error={new Error("Database unavailable")}>hidden</DataState>,
  );
  expect(screen.getByRole("alert")).toHaveTextContent("Database unavailable");
  expect(screen.queryByText("hidden")).not.toBeInTheDocument();
});

it("allows the mobile navigation to close with Escape", async () => {
  mount();
  const trigger = screen.getByRole("button", { name: "Open navigation" });
  await userEvent.click(trigger);
  expect(trigger).toHaveAttribute("aria-expanded", "true");
  await userEvent.keyboard("{Escape}");
  expect(trigger).toHaveAttribute("aria-expanded", "false");
});
