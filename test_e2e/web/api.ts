// Test setup through the server's HTTP API: what a spec arranges and waits on
// before driving the browser.
import { expect, type APIRequestContext } from "@playwright/test";

const API = "/api/v0";
const TERMINAL_JOB_STATUSES = ["COMPLETED", "FAILED", "CANCELLED"];

async function getJson<T>(api: APIRequestContext, url: string): Promise<T> {
  const res = await api.get(`${API}${url}`);
  expect(res.ok(), `GET ${url}: ${res.status()} ${await res.text()}`).toBe(true);
  return (await res.json()) as T;
}

type SandboxFile = { status: string; job_ids: string[] | null };

/** Every sandbox submission is done and its jobs are terminal.
 *
 * A submission's jobs outlive the test that made it: their retries would land
 * in a later test's idle window on the same server and read as polling. */
export async function waitForSandboxSettled(api: APIRequestContext, timeoutMs = 60_000): Promise<void> {
  await expect
    .poll(
      async () => {
        const files = (await getJson<{ items: SandboxFile[] }>(api, "/sandbox")).items;
        if (!files.every((f) => f.status === "submitted" || f.status === "failed")) return false;
        for (const id of files.flatMap((f) => f.job_ids ?? [])) {
          const job = await getJson<{ status: string }>(api, `/jobs/${id}`);
          if (!TERMINAL_JOB_STATUSES.includes(job.status)) return false;
        }
        return true;
      },
      { message: `sandbox jobs did not settle within ${timeoutMs} ms`, timeout: timeoutMs, intervals: [200] },
    )
    .toBe(true);
}
