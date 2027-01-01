import { expect, it, vi } from "vitest";
import { getJson } from "../lib/api";
it("propagates cancellation and never substitutes an HTTP failure", async () => {
  const fetcher = vi.fn().mockResolvedValue(
    new Response(JSON.stringify({ detail: "Database unavailable" }), {
      status: 503,
      headers: { "Content-Type": "application/json" },
    }),
  );
  vi.stubGlobal("fetch", fetcher);
  const signal = new AbortController().signal;
  await expect(getJson("/demand/latest", signal)).rejects.toThrow(
    "Database unavailable",
  );
  expect(fetcher.mock.calls[0][1]).toMatchObject({ signal, cache: "no-store" });
});
it("rejects an HTML shell incorrectly returned for an API request", async () => {
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(
      new Response("<html>SPA</html>", {
        headers: { "Content-Type": "text/html" },
      }),
    ),
  );
  await expect(getJson("/demand/latest")).rejects.toThrow(
    "did not return JSON",
  );
});
