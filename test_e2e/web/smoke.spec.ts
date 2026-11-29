// Golden-path smoke tests for the operator UI: shell, prompt routing, the task
// view's logs and layout, and the job graph.
import { mkdirSync } from "node:fs";

import { jobTasks, seedGraphJob, submitJob, waitForJobCompleted, waitForTask } from "./api";
import { expect, openPage, spaBuilt, test } from "./fixtures";

test.skip(!spaBuilt, "SPA build missing; run `npm run build`");

const SAMPLE_TASKS = "aaiclick.orchestration.fixtures.sample_tasks";
const TASK_WITH_OUTPUT = `${SAMPLE_TASKS}.task_with_output`;

let outputTaskId: string;

test.beforeAll(async ({ api }) => {
  // One finished `task_with_output` run, shared by the read-only task-view tests.
  outputTaskId = (await waitForTask(api, await submitJob(api, TASK_WITH_OUTPUT), "COMPLETED")).id;
});

// req: user_guide/ui/home
test("home loads", async ({ page, shot }) => {
  // Root URL renders the SPA shell; openPage waits for the header prompt.
  await openPage(page, "/");
  await shot("home");
});

// req: user_guide/ui/jobs-list
test("jobs view loads", async ({ page, shot }) => {
  await openPage(page, "/?p=@jobs");
  // The prompt input is populated with the value from the URL.
  await expect(page.locator("#prompt")).toHaveValue("@jobs");
  await shot("jobs-view");
});

// req: user_guide/ui/home
test("home chip returns home", async ({ page, shot }) => {
  // The "← home" chip emits the empty prompt, which must still navigate.
  await openPage(page, "/?p=@jobs");
  await page.getByText("← home").click();
  await page.waitForURL((url) => !url.search.includes("p="));
  await expect(page.locator("#prompt")).toHaveValue("");
  await shot("home-chip");
});

// req: user_guide/ui/prompt-drives-the-view
test("prompt updates url", async ({ page, shot }) => {
  await openPage(page, "/");
  await page.fill("#prompt", "@registered");
  await page.waitForURL((url) => url.search.includes("p=%40registered") || url.search.includes("p=@registered"));
  await shot("prompt-registered");
});

// req: user_guide/ui/task-detail
test("task view shows logs", async ({ page, shot }) => {
  // Opens `@task <id>` for a job that printed to stdout/stderr — exercising the
  // cross-host `task_logs` read path, the per-stream styling, and the 64-bit
  // string-id round-trip end to end (a rounded id would 404 and show no logs).
  await openPage(page, `/?p=@task ${outputTaskId}`);
  const logs = page.locator("div.logs");
  await logs.getByText("This is stdout").waitFor({ timeout: 15_000 });
  await logs.getByText("Error message").waitFor({ timeout: 15_000 });
  await shot("task-logs");

  // Stream provenance: stderr lines carry the src-stderr marker, stdout lines don't.
  await expect(logs.locator(".src-stderr", { hasText: "Error message" })).toHaveCount(1);
  await expect(logs.locator(".src-stderr", { hasText: "This is stdout" })).toHaveCount(0);
});

// req: user_guide/ui/task-detail
test("task view switches between attempts", async ({ page, api, shot }, testInfo) => {
  // A retried task offers one "Task tries" button per run, colored by how the
  // run ended; the latest is shown by default and clicking an earlier one shows
  // that run's own output, ending with its traceback.
  mkdirSync(testInfo.outputDir, { recursive: true });
  const jobId = await submitJob(api, `${SAMPLE_TASKS}.flaky_task`, {
    kwargs: { counter_file: testInfo.outputPath("attempts") },
    maxRetries: 2,
  });
  const taskId = (await waitForTask(api, jobId, "COMPLETED")).id;

  await openPage(page, `/?p=@task ${taskId}`);
  const logs = page.locator("div.logs");
  await logs.getByText("Attempt 3", { exact: true }).waitFor({ timeout: 15_000 });
  await expect(logs.getByTestId("log-try-1").locator(".try-sq.b-FAILED")).toHaveCount(1);
  await expect(logs.getByTestId("log-try-3").locator(".try-sq.b-COMPLETED")).toHaveCount(1);
  await expect(logs.getByTestId("log-try-3")).toHaveAttribute("aria-pressed", "true");
  await shot("task-tries-latest");

  // The task finally succeeded, so no stale error box from an earlier try.
  await expect(page.locator(".detail-head .err")).toHaveCount(0);

  await logs.getByTestId("log-try-1").click();
  await logs.getByText("Attempt 1", { exact: true }).waitFor({ timeout: 15_000 });
  await expect(logs.getByText("Attempt 3", { exact: true })).toHaveCount(0);
  // The failed try's own log ends with its exception, traceback included.
  await expect(logs.locator(".tone-error", { hasText: "RuntimeError: Attempt 1, need 3" })).toHaveCount(1);
  await expect(logs.locator(".tone-error", { hasText: "Traceback (most recent call last)" })).toHaveCount(1);
  await shot("task-tries-first");
});

// req: user_guide/ui/task-detail
test("task view colors logs by keyword", async ({ page, api, shot }) => {
  // Lines are colored by keyword, timestamps show only when toggled, and the
  // toggle survives a reload.
  const jobId = await submitJob(api, `${SAMPLE_TASKS}.task_with_keyword_lines`);
  const taskId = (await waitForTask(api, jobId, "COMPLETED")).id;
  await openPage(page, `/?p=@task ${taskId}`);

  const logs = page.locator("div.logs");
  await logs.locator(".tone-error", { hasText: "error line" }).waitFor({ timeout: 15_000 });
  await expect(logs.locator(".tone-warning", { hasText: "warning line" })).toHaveCount(1);
  await expect(logs.locator(".tone-plain", { hasText: "plain line" })).toHaveCount(1);

  const color = (cls: string) =>
    logs
      .locator(cls)
      .first()
      .evaluate((el) => getComputedStyle(el).color);
  expect(await color(".tone-error")).not.toBe(await color(".tone-plain"));

  await expect(logs.locator(".ts")).toHaveCount(0);
  await shot("task-logs-keywords");
  await page.getByLabel("Show timestamps").check();
  await logs.locator(".ts").first().waitFor({ timeout: 5_000 });
  await shot("task-logs-timestamps");

  await page.reload();
  await logs.locator(".ts").first().waitFor({ timeout: 15_000 });
  await expect(page.getByLabel("Show timestamps")).toBeChecked();
});

test("job graph view renders nodes", async ({ page, api, shot }) => {
  // `@job <ref> graph` renders a React Flow canvas with a node per task.
  const jobId = await submitJob(api, `${SAMPLE_TASKS}.simple_task`);
  // The task row is authoritative — wait for it before driving the browser so
  // a render failure is not confused with the job not having started.
  await waitForTask(api, jobId);

  await openPage(page, `/?p=@job ${jobId} graph`);
  await page.getByTestId("job-graph").waitFor({ timeout: 15_000 });
  await page.locator(".gnode").first().waitFor({ timeout: 15_000 });
  expect(await page.locator(".gnode").count()).toBeGreaterThanOrEqual(1);
  await shot("job-graph-simple");
  // Let the job finish here: its completion signal would otherwise land in
  // the live specs' idle windows, which run next, and read as polling.
  await waitForJobCompleted(api, jobId);
});

test("task view meta cells do not overflow", async ({ page, shot }) => {
  // Grid and flex items default to `min-width: auto` and refuse to shrink below
  // their content, so an unbreakable entrypoint or snowflake id used to spill
  // across the neighbouring cell.
  await openPage(page, `/?p=@task ${outputTaskId}`);
  await page.locator(".meta div").first().waitFor();
  await shot("task-meta");

  const overflowing = await page.$$eval(".meta div", (els) =>
    els.filter((el) => el.scrollWidth > el.clientWidth).map((el) => el.textContent),
  );
  expect(overflowing, "meta cells overflow their column").toEqual([]);
});

test("task view entrypoint has its own row and copies", async ({ page, shot }) => {
  // The entrypoint gets the whole meta row: it fits, so only copy is offered.
  await openPage(page, `/?p=@task ${outputTaskId}`);
  const cell = page.locator(".meta .meta-wide");
  await cell.waitFor({ timeout: 15_000 });
  const cellWidth = await cell.evaluate((el) => el.getBoundingClientRect().width);
  const metaWidth = await page.locator(".meta").evaluate((el) => el.clientWidth);
  expect(Math.abs(cellWidth - metaWidth)).toBeLessThanOrEqual(1);

  const value = cell.getByTestId("truncated");
  const copy = cell.getByTestId("truncated-copy");
  await copy.waitFor();
  expect(await value.evaluate((el) => el.scrollWidth > el.clientWidth)).toBe(false);
  await expect(cell.getByTestId("truncated-toggle")).toHaveCount(0);
  await shot("task-entrypoint-row");

  await page.context().grantPermissions(["clipboard-read", "clipboard-write"]);
  await copy.click();
  expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(TASK_WITH_OUTPUT);
});

test("task view logs fill the window", async ({ page, shot }) => {
  // Header and logs fit on one screen: the logs take the remaining height.
  await openPage(page, `/?p=@task ${outputTaskId}`);
  const logs = page.locator(".task-page > .logs");
  await logs.waitFor({ timeout: 15_000 });
  await shot("task-logs-fill");

  const mainFits = () =>
    page.evaluate(() => {
      const m = document.querySelector("main")!;
      return m.scrollHeight <= m.clientHeight;
    });
  expect(await mainFits()).toBe(true);
  const contentBottom = await page.evaluate(() => {
    const m = document.querySelector("main")!;
    return m.getBoundingClientRect().bottom - parseFloat(getComputedStyle(m).paddingBottom);
  });
  const box = (await logs.boundingBox())!;
  expect(Math.abs(box.y + box.height - contentBottom)).toBeLessThanOrEqual(2);

  // Long output scrolls inside the panel, not the page.
  await logs.evaluate((el) => {
    for (let i = 0; i < 500; i++) el.append(Object.assign(document.createElement("div"), { textContent: `line ${i}` }));
  });
  expect(await mainFits()).toBe(true);
  expect(await logs.evaluate((el) => el.scrollHeight > el.clientHeight)).toBe(true);
});

test("task view truncates a long entrypoint from the start", async ({ page, shot }) => {
  // On a narrow screen the entrypoint stays on one line, keeps its tail, and
  // expands. The elision is done in CSS so it fits the column exactly; the
  // assertions therefore check rendered geometry, not a character count.
  await page.setViewportSize({ width: 420, height: 800 });
  await openPage(page, `/?p=@task ${outputTaskId}`);
  const value = page.locator(".meta").getByTestId("truncated");
  const toggle = page.locator(".meta").getByTestId("truncated-toggle");
  await value.waitFor({ timeout: 15_000 });

  // Collapsed: one line, and clipped (so an ellipsis is actually showing).
  const collapsedHeight = (await value.boundingBox())!.height;
  expect(await value.evaluate((el) => el.scrollWidth > el.clientWidth)).toBe(true);
  expect(await value.evaluate((el) => getComputedStyle(el).direction)).toBe("rtl");
  await expect(toggle).toHaveAttribute("aria-label", "Show all");
  await shot("task-entrypoint-collapsed");

  await toggle.click();
  await page.locator(".meta [data-testid='truncated-toggle'][aria-expanded='true']").waitFor();
  await shot("task-entrypoint-expanded");

  await expect(toggle).toHaveAttribute("aria-label", "Show less");
  expect((await value.boundingBox())!.height).toBeGreaterThan(collapsedHeight);
  await expect(value).toHaveText(TASK_WITH_OUTPUT);
});

// req: user_guide/ui/task-detail
test("task view says a queued task has not started", async ({ page, api, shot }) => {
  // The three empty log states mean different things — nothing yet, nothing
  // flushed, nothing at all — and only the last is a final answer. A queued
  // task also has nothing to poll for, so the panel shows no polling badge and
  // the view never asks `/tasks/{id}/logs` at all: `runs` on the task record
  // already says there is nothing to read.
  //
  // Uses the seeded demo graph: `report` waits on a task seeded as RUNNING with
  // no process behind it, so no worker in either mode ever claims it and there
  // is no race to catch it queued.
  const jobId = seedGraphJob("smoke_queued");
  const report = (await jobTasks(api, jobId)).find((t) => t.name === "report")!;

  const requests: string[] = [];
  page.on("request", (req) => requests.push(req.url()));
  await openPage(page, `/?p=@task ${report.id}`);
  const panel = page.locator(".logs");
  await panel.waitFor({ timeout: 15_000 });
  await expect(panel).toContainText("has not started");
  await expect(page.getByTestId("live-status"), "a queued task's logs must not claim to be polling").toHaveCount(1);
  expect(
    requests.filter((u) => u.endsWith("/logs")),
    "a task with no runs fetched its logs",
  ).toEqual([]);
  await shot("task-logs-not-started");
});
