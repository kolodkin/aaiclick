// Test setup through the server's HTTP API: what a spec arranges and waits on
// before driving the browser.
import { execFileSync } from "node:child_process";
import path from "node:path";

import { expect, type APIRequestContext } from "@playwright/test";

import type {
  JobDetail,
  JobGraphView,
  JobStatus,
  JobView,
  SandboxFileView,
  TaskStatus,
  TaskView,
} from "../../src/api/types";
import { isTerminalTask } from "../../src/lib/status";
import type { components } from "../../src/api/schema";

type JobStatsView = components["schemas"]["JobStatsView"];

const API = "/api/v0";
const SEED = path.join(import.meta.dirname, "seed.py");
const TERMINAL_JOB_STATUSES: JobStatus[] = ["COMPLETED", "FAILED", "CANCELLED"];

export const SAMPLE_TASKS = "aaiclick.orchestration.fixtures.sample_tasks";

/** The tasks `seed.py graph` creates, in `DEFAULT_STATES` order. */
export const DEFAULT_TASKS = [
  "build_image",
  "extract",
  "transform_a",
  "transform_b",
  "validate",
  "enrich",
  "load",
  "notify",
  "report",
];

/** Seeded state for one task, as `seed.py`'s `TaskState` fields. */
export type TaskState = {
  status: TaskStatus;
  error?: string | null;
  started_offset_s?: number | null;
  completed_offset_s?: number | null;
};

type GraphSeed = { states?: Record<string, TaskState>; jobStatus?: JobStatus };

/** Every seeded task finished, each running for `durationS` seconds. */
export function completedStates(durationS: number): Record<string, TaskState> {
  return Object.fromEntries(
    DEFAULT_TASKS.map((name) => [name, { status: "COMPLETED", started_offset_s: 0, completed_offset_s: durationS }]),
  );
}

/** Run `seed.py` and parse its one JSON line. Only for what the API cannot do:
 * each call starts a Python process, so never call it in a poll loop. */
export function seed(args: string[]): unknown {
  let out: string;
  try {
    out = execFileSync("uv", ["run", "--frozen", "python", SEED, ...args], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    });
  } catch (err) {
    throw new Error(`seed.py ${args.join(" ")} failed:\n${(err as { stderr?: string }).stderr ?? err}`);
  }
  return JSON.parse(out);
}

/** Create `count` demo graph jobs (see `seed.py`) in one process; return their ids. */
export function seedGraphJobs(name: string, count: number, opts: GraphSeed = {}): string[] {
  const args = ["graph", name, "--count", String(count), "--states", JSON.stringify(opts.states ?? {})];
  if (opts.jobStatus) args.push("--job-status", opts.jobStatus);
  return (seed(args) as { job_ids: string[] }).job_ids;
}

export function seedGraphJob(name: string, opts: GraphSeed = {}): string {
  return seedGraphJobs(name, 1, opts)[0];
}

/** A completed job's native result, as `get_job_result` resolves it. */
export function jobResult(jobId: string): unknown {
  return (seed(["result", jobId]) as { result: unknown }).result;
}

export async function getJson<T>(api: APIRequestContext, url: string): Promise<T> {
  const res = await api.get(`${API}${url}`);
  expect(res.ok(), `GET ${url}: ${res.status()} ${await res.text()}`).toBe(true);
  return (await res.json()) as T;
}

async function postJson<T>(api: APIRequestContext, url: string, data: object): Promise<T> {
  const res = await api.post(`${API}${url}`, { data });
  expect(res.ok(), `POST ${url}: ${res.status()} ${await res.text()}`).toBe(true);
  return (await res.json()) as T;
}

/** Register `entrypoint` under `name`. */
export async function registerJob(api: APIRequestContext, name: string, entrypoint: string): Promise<void> {
  await postJson(api, "/registered-jobs", { name, entrypoint });
}

/** Start a one-task job and return its id. The job is named after the
 * entrypoint's last segment unless `name` is given, which registers it first. */
export async function submitJob(
  api: APIRequestContext,
  entrypoint: string,
  opts: { name?: string; kwargs?: object; maxRetries?: number } = {},
): Promise<string> {
  const kwargs = opts.kwargs ?? {};
  if (opts.maxRetries) {
    // The run-job API has no max_retries, so retried jobs are created in-process.
    const name = opts.name ?? entrypoint.split(".").at(-1)!;
    const args = ["submit", name, entrypoint, "--kwargs", JSON.stringify(kwargs)];
    return (seed([...args, "--max-retries", String(opts.maxRetries)]) as { job_id: string }).job_id;
  }
  let runName = entrypoint;
  if (opts.name) {
    await registerJob(api, opts.name, entrypoint);
    runName = opts.name;
  }
  return (await postJson<JobView>(api, "/jobs:run", { name: runName, kwargs })).id;
}

/** The job's tasks, in creation order. */
export async function jobTasks(api: APIRequestContext, jobId: string): Promise<TaskView[]> {
  return (await getJson<JobDetail>(api, `/jobs/${jobId}`)).tasks;
}

/** The job's first task once it exists — and has reached `status`, if given. */
export async function waitForTask(api: APIRequestContext, jobId: string, status?: TaskStatus): Promise<TaskView> {
  let task: TaskView | undefined;
  await expect
    .poll(
      async () => {
        task = (await jobTasks(api, jobId))[0];
        return task !== undefined && (status === undefined || task.status === status);
      },
      { message: `job ${jobId}: task did not reach ${status ?? "existence"}`, timeout: 30_000, intervals: [100] },
    )
    .toBe(true);
  return task!;
}

/** Wait for a terminal status; fail unless COMPLETED.
 *
 * The failure message is what `aaiclick job wait` prints — every failed task's
 * full error — so a CI log shows why the job failed, not just that it did. */
export async function waitForJobCompleted(api: APIRequestContext, jobId: string): Promise<void> {
  let stats: JobStatsView | undefined;
  await expect
    .poll(
      async () => {
        stats = await getJson<JobStatsView>(api, `/jobs/${jobId}/stats`);
        return TERMINAL_JOB_STATUSES.includes(stats.job_status);
      },
      { message: `job ${jobId} did not finish`, timeout: 120_000, intervals: [200] },
    )
    .toBe(true);
  if (stats!.job_status === "COMPLETED") return;
  // A cascade marks every downstream task UPSTREAM_FAILED with one constant
  // error, so prefer the tasks that failed directly.
  let failed = stats!.tasks.filter((t) => t.status === "FAILED");
  if (!failed.length) failed = stats!.tasks.filter((t) => isTerminalTask(t.status) && t.status !== "COMPLETED");
  const lines = failed.map((t) => `  Task ${t.id} (${t.entrypoint})\n    ${t.error ?? ""}`);
  throw new Error(`Job '${stats!.job_name}' (id=${jobId}) ended as ${stats!.job_status}:\n${lines.join("\n")}`);
}

export async function jobGraph(api: APIRequestContext, jobId: string): Promise<JobGraphView> {
  return getJson<JobGraphView>(api, `/jobs/${jobId}/graph`);
}

/** Every sandbox submission is done and its jobs are terminal.
 *
 * A submission's jobs outlive the test that made it: their retries would land
 * in a later test's idle window on the same server and read as polling. */
export async function waitForSandboxSettled(api: APIRequestContext): Promise<void> {
  await expect
    .poll(
      async () => {
        const files = (await getJson<{ items: SandboxFileView[] }>(api, "/sandbox")).items;
        if (!files.every((f) => f.status === "submitted" || f.status === "failed")) return false;
        const jobs = await Promise.all(
          files.flatMap((f) => f.job_ids ?? []).map((id) => getJson<JobView>(api, `/jobs/${id}`)),
        );
        return jobs.every((job) => TERMINAL_JOB_STATUSES.includes(job.status));
      },
      { message: "sandbox jobs did not settle", timeout: 60_000, intervals: [200] },
    )
    .toBe(true);
}
