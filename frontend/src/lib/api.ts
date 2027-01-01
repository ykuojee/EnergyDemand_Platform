export async function getJson<T>(
  path: string,
  signal?: AbortSignal,
): Promise<T> {
  const response = await fetch(`/api/v1${path}`, {
    signal,
    cache: "no-store",
    headers: { Accept: "application/json" },
  });
  if (!response.ok) {
    let message = `Data service returned ${response.status}.`;
    try {
      const payload = await response.json();
      if (typeof payload.detail === "string") message = payload.detail;
    } catch {
      /* HTTP error without JSON */
    }
    throw new Error(message);
  }
  const type = response.headers.get("content-type") || "";
  if (!type.includes("application/json"))
    throw new Error("The data service did not return JSON.");
  return response.json();
}
