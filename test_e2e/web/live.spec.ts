// Live updates over `/events`, proven by the absence of polling.
//
// Each test watches the request log over an idle window, so another worker's
// job would trigger a refetch and read as polling: the `live` project runs this
// file alone, after the parallel specs.

import type { APIRequestContext } from "@playwright/test";

import { POLL_FALLBACK_MS } from "../../src/api/events";
import type { TaskView } from "../../src/api/types";

import { SAMPLE_TASKS, submitJob, waitForTask } from "./api";
import { expect, openPage, test, uniq } from "./fixtures";

test.describe.configure({ mode: "serial" });

const SLOW_TASK = `${SAMPLE_TASKS}.slow_task`;
// Mirrors the `steps` default in that fixture: the last line it logs.
const SLOW_TASK_STEPS = 20;

/** Start `slow_task` and return its job id and task once the task exists.
 *
 * The task runs for a few seconds, so the caller has a window in which the UI
 * shows a non-terminal state that must then change on its own. Long enough that
 * page load plus the first assertions land well inside its lifetime, and spans
 * several 2 s log flushes so a running poll sees one. The tests wait for the
 * real end, not this number. */
async function submitSlowJob(api: APIRequestContext): Promise<[string, TaskView]> {
  const jobId = await submitJob(api, SLOW_TASK, { kwargs: { seconds: 8 } });
  return [jobId, await waitForTask(api, jobId)];
}

test("jobs view updates live without polling", async ({ page, api, shot }) => {
  // The request log is the evidence: over an idle window longer than the
  // polling fallback the page must fetch `/jobs` zero times, and it must hold
  // exactly one `/events` stream. Only then is a job created under a name
  // unique to this run — its row appearing at the top as COMPLETED shows the
  // stream delivered. Rows carry no id and the list is capped, so the name is
  // the discriminator.
  //
  // The view's own liveness badge is asserted alongside: a streamed page looks
  // exactly like a polled one, so the badge is what makes the `sse-*`
  // screenshots readable evidence.
  const requests: string[] = [];
  page.on("request", (req) => requests.push(req.url()));
  await openPage(page, "/?p=@jobs");
  await page.locator("table").waitFor();

  const seen = requests.length;
  await page.waitForTimeout(POLL_FALLBACK_MS + 500);
  const idle = requests.slice(seen).filter((u) => u.includes("/api/v0/jobs"));
  expect(idle, "jobs list polled while the stream was up").toEqual([]);
  const streams = requests.filter((u) => u.endsWith("/api/v0/events"));
  expect(streams, "expected one open /events stream").toHaveLength(1);
  // The view reports it too, so a silent fallback to polling is visible to an
  // operator instead of looking identical to a working stream.
  await expect(page.getByTestId("live-status")).toContainText("live");
  await shot("sse-idle-no-polling");

  const jobName = uniq("async_task");
  await submitJob(api, `${SAMPLE_TASKS}.async_task`, { name: jobName });
  const newest = page.locator("tbody tr").first();
  await newest.getByText(jobName, { exact: true }).waitFor({ timeout: 5_000 });
  await shot("sse-row-arrived");
  // No timer-driven fetch of /jobs happened in the idle window above, so
  // /events is the only path the row and its status could have taken.
  await newest.getByText("COMPLETED", { exact: true }).waitFor({ timeout: 5_000 });
  await shot("sse-row-completed");
});

test("job graph updates live without polling", async ({ page, api, shot }) => {
  // The jobs-list test proves a *row* arrives over the stream; this proves the
  // same for a view with its own query. The graph is opened while its only task
  // is still running, the request log is watched for `/graph` fetches, and the
  // node is required to reach COMPLETED anyway — which it can only do if the
  // invalidation came from `/events`.
  const [jobId] = await submitSlowJob(api);

  const requests: string[] = [];
  page.on("request", (req) => requests.push(req.url()));
  await openPage(page, `/?p=@job ${jobId} graph`);
  await page.getByTestId("job-graph").waitFor({ timeout: 15_000 });
  const node = page.locator(".gnode").first();
  await node.waitFor({ timeout: 15_000 });

  await expect(page.getByTestId("live-status")).toHaveAttribute("data-mode", "live");
  const before = await node.innerText();
  expect(before, "task already finished before the graph opened").not.toContain("COMPLETED");
  await shot("sse-graph-running");

  let seen = requests.length;
  await node.getByText("COMPLETED", { exact: true }).waitFor({ timeout: 30_000 });
  const graphFetches = requests.slice(seen).filter((u) => u.includes("/graph"));
  expect(graphFetches.length, "the graph never refetched, so nothing could have changed on screen").toBeGreaterThan(0);
  // One refetch per change signal is expected; a *timer* would keep firing
  // after the job finished, so the proof is the absence of polling in the idle
  // window below rather than the count here. The task's completion and its
  // job's rollup share one commit, so no later signal is due.
  seen = requests.length;
  await page.waitForTimeout(POLL_FALLBACK_MS + 500);
  const idle = requests.slice(seen).filter((u) => u.includes("/graph"));
  expect(idle, "graph polled while the stream was up").toEqual([]);
  await shot("sse-graph-completed");
});

test("task view separates streamed status from polled logs", async ({ page, api, shot }) => {
  // Both halves update on screen while the task runs, by different means:
  // `/tasks/{id}` is invalidated by `/events` and must not be polled, while
  // `/tasks/{id}/logs` has no commit to hang a signal on and keeps its own 2 s
  // timer. Asserting both in one test keeps the distinction from quietly
  // regressing into "everything polls" or "everything streams".
  const [, task] = await submitSlowJob(api);

  const requests: string[] = [];
  page.on("request", (req) => requests.push(req.url()));
  await openPage(page, `/?p=@task ${task.id}`);
  await page.locator(".logs-toolbar").waitFor();

  // The record reading "live" is what makes the logs reading "polling"
  // meaningful: the stream is demonstrably up, so the logs are on a timer by
  // their own policy rather than by falling back.
  const badges = page.getByTestId("live-status");
  await expect(badges.nth(0), "task record should report the stream").toHaveAttribute("data-mode", "live");
  await expect(badges.nth(1), "logs should report their own timer").toHaveAttribute("data-mode", "polling");
  const linesBefore = await page.locator(".log-line").count();
  await shot("sse-task-running");

  let seen = requests.length;
  // Wait, don't sample at COMPLETED: the terminal refetch may still be in
  // flight. A still-live logs badge proves a running poll brought the lines.
  await page.waitForFunction((n) => document.querySelectorAll(".log-line").length > n, linesBefore, {
    timeout: 30_000,
  });
  await expect(
    page.locator(".logs-toolbar").getByTestId("live-status"),
    "log lines did not accumulate while the task ran",
  ).toHaveCount(1);
  await page.getByText("COMPLETED", { exact: true }).first().waitFor({ timeout: 30_000 });
  const logPolls = requests.slice(seen).filter((u) => u.endsWith("/logs"));
  expect(logPolls.length, "logs never refetched, so no new lines could have appeared").toBeGreaterThan(0);
  // Going terminal stops the timer, so the lines written since the last poll
  // need one final fetch. Nothing else would collect them — this key is not in
  // LIVE_KEYS, so no `changed` frame touches it — and the panel would sit a poll
  // interval short of the truth for good.
  await page.getByText(`step ${SLOW_TASK_STEPS} of ${SLOW_TASK_STEPS}`).waitFor({ timeout: 10_000 });
  await shot("sse-task-completed");

  // The job went terminal in the task's commit, so nothing more commits, no
  // signal fires, and neither half may fetch. A timer would keep going
  // regardless, which is exactly the difference under test.
  seen = requests.length;
  await page.waitForTimeout(POLL_FALLBACK_MS + 500);
  const idle = requests.slice(seen).filter((u) => u.includes(`/tasks/${task.id}`));
  expect(idle, "task view kept fetching after the task finished").toEqual([]);
});

test("a change during a view's first load is not lost", async ({ page, api }) => {
  // The first answer is read before the task runs and delivered after it has
  // started and the stream is up: every signal so far fell inside that load.
  const [, task] = await submitSlowJob(api);
  let held = false;
  await page.route(`**/api/v0/tasks/${task.id}`, async (route) => {
    if (held) return route.continue();
    held = true;
    const response = await route.fetch();
    const early = { ...(await response.json()), status: "PENDING", runs: 0 };
    await page.waitForTimeout(3_000);
    await route.fulfill({ response, json: early });
  });

  await openPage(page, `/?p=@task ${task.id}`);
  const badges = page.getByTestId("live-status");
  await expect(badges.nth(1), "the logs of the running task never appeared").toHaveAttribute("data-mode", "polling", {
    timeout: 5_000,
  });
});
