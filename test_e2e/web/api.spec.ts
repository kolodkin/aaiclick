// The setup helpers' failure contract: a broken seed or a failed job must say
// why, not leave the spec to time out or fail on a parse error.
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

import { SAMPLE_TASKS, jobTasks, seed, seedGraphJobs, submitJob, waitForJobCompleted } from "./api";
import { expect, test } from "./fixtures";
import { modeFor } from "./mode";

const FAILING_TASK = `${SAMPLE_TASKS}.failing_task`;

test("a seed.py error surfaces its stderr", () => {
  expect(() => seed(["graph"])).toThrow(/usage:/);
});

test("seed.py rejects an unknown job status", () => {
  expect(() => seed(["graph", "bad_status", "--job-status", "BOGUS"])).toThrow(/invalid choice: 'BOGUS'/);
});

test("a failed job reports each failed task's entrypoint and error", async ({ api }) => {
  const jobId = await submitJob(api, FAILING_TASK);
  await expect(waitForJobCompleted(api, jobId)).rejects.toThrow(/\(failing_task\)\s+This task failed intentionally/);
});

test("the test timeout leaves room for the longest helper wait", () => {
  // waitForJobCompleted waits up to 120 s; a shorter test timeout would kill
  // the test first, with a message that never names the job.
  expect(test.info().timeout).toBeGreaterThan(120_000);
});

test("seeded task states are never claimed by a worker", async ({ api }) => {
  // The seed once committed a runnable PENDING build_image before writing its
  // states; a worker polling in between ran it to COMPLETED. That hit a few
  // jobs in 100, so seed 100 (one process) and check none moved.
  const ids = seedGraphJobs("claim_race", 100, { states: { build_image: { status: "RUNNING", started_offset_s: 0 } } });
  await new Promise((resolve) => setTimeout(resolve, 3_000));
  // One request at a time: a burst of 100 holds 100 server connections to
  // Postgres, its whole default limit.
  const builds: string[] = [];
  for (const id of ids) builds.push((await jobTasks(api, id)).find((t) => t.name === "build_image")!.status);
  expect(builds.filter((status) => status !== "RUNNING")).toEqual([]);
});

test("serve.py refuses to wipe a root outside the repo's tmp/", () => {
  // Run by hand with a real root exported (~/.aaiclick), its reset would
  // delete that store.
  const root = mkdtempSync(path.join(tmpdir(), "aaiclick-real-"));
  writeFileSync(path.join(root, "keep"), "");
  const run = () =>
    execFileSync("uv", ["run", "--frozen", "python", "test_e2e/web/serve.py", "--port", "1"], {
      env: { ...process.env, AAICLICK_LOCAL_ROOT: root, AAICLICK_SANDBOX: path.join(root, "s.git") },
      stdio: "pipe",
      // A regressed guard would start the server instead of exiting.
      timeout: 30_000,
    });
  expect(run).toThrow(/refusing to reset/);
  expect(existsSync(path.join(root, "keep"))).toBe(true);
});

test("the suite runs all local or all distributed, never half", () => {
  const ch = "clickhouse://default:x@localhost:8123/default";
  const sql = "postgresql+asyncpg://aaiclick:x@localhost:5432/aaiclick";
  expect(modeFor({})).toBe("local");
  expect(modeFor({ AAICLICK_CH_URL: ch, AAICLICK_SQL_URL: sql })).toBe("dist");
  expect(() => modeFor({ AAICLICK_CH_URL: ch })).toThrow(/both .* or neither/);
  expect(() => modeFor({ AAICLICK_SQL_URL: sql })).toThrow(/both .* or neither/);
});
