// The setup helpers' failure contract: a broken seed or a failed job must say
// why, not leave the spec to time out or fail on a parse error.
import { seed, submitJob, waitForJobCompleted } from "./api";
import { expect, test } from "./fixtures";

const FAILING_TASK = "aaiclick.orchestration.fixtures.sample_tasks.failing_task";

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
