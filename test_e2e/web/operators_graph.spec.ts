// The graph of a real `map()` / `reduce()` run.
//
// Each job runs on the mode's worker: the expander creates the partition tasks
// at runtime, the finalize task joins them, and a consumer task reads the
// output. The result proves the consumer waited for every partition; the graph
// view then draws every node the run produced, including the runtime-created
// ones.
import type { Page } from "@playwright/test";

import { jobGraph, jobResult, submitJob, waitForJobCompleted } from "./api";
import { expect, openPage, spaBuilt, test } from "./fixtures";

test.skip(!spaBuilt, "SPA build missing; run `npm run build`");

const PIPELINES = "aaiclick.orchestration.fixtures.operator_pipelines";

type Scenario = {
  job: string;
  partName: string;
  partCount: number;
  frame: string;
  partGroups: string[];
  result: unknown;
};

// Five rows at partition=2: map makes 3 parts in one group; reduce makes layers
// of 3, 2 and 1 parts. Either way the part groups nest in one frame per call.
const SCENARIOS: Scenario[] = [
  {
    job: "map_pipeline",
    partName: "_map_part",
    partCount: 3,
    frame: "map",
    partGroups: ["parts"],
    result: [2, 4, 6, 8, 10],
  },
  {
    job: "reduce_pipeline",
    partName: "_reduce_part",
    partCount: 6,
    frame: "reduce",
    partGroups: ["layer_0", "layer_1", "layer_2"],
    result: [15],
  },
];

// Task nodes besides the parts: the entry task, create_values, the expander,
// the finalize task and the consumer.
const FIXED_TASKS = 5;

/** The on-screen box of the group frame titled `name`. */
async function groupBox(page: Page, name: string) {
  const title = page.getByText(name, { exact: true });
  return (await page.getByTestId("group-node").filter({ has: title }).boundingBox())!;
}

for (const s of SCENARIOS) {
  test(`operator graph draws the run: ${s.job}`, async ({ page, api, shot }) => {
    // The consumer reads the filled output, and the graph shows every runtime
    // node: the parts inside their group frames, the finalize join, and the hold
    // edge from finalize to the consumer — all drawn inside one frame per call.
    const jobId = await submitJob(api, `${PIPELINES}.${s.job}`);
    await waitForJobCompleted(api, jobId);
    expect(jobResult(jobId)).toEqual(s.result);

    const graph = await jobGraph(api, jobId);
    const names = Object.fromEntries(graph.nodes.map((n) => [n.id, n.name]));
    const parent = (name: string, group: string | null) =>
      graph.nodes.filter((n) => n.name === name && (n.parent_group_id ? names[n.parent_group_id] : null) === group)
        .length;
    const edges = graph.edges.map((e) => `${names[e.source_id]}>${names[e.target_id]}`);
    const groups = graph.nodes.filter((n) => n.kind === "group").map((n) => n.name);

    expect(groups.sort()).toEqual([s.frame, ...s.partGroups].sort());
    expect(parent(s.frame, null)).toBe(1);
    for (const group of s.partGroups) expect(parent(group, s.frame)).toBe(1);
    expect(parent(`_expand_${s.frame}`, s.frame)).toBe(1);
    expect(parent("_finalize", s.frame)).toBe(1);
    expect(s.partGroups.reduce((sum, g) => sum + parent(s.partName, g), 0)).toBe(s.partCount);
    expect(edges).toContain(`${s.partGroups.at(-1)}>_finalize`);
    expect(edges).toContain("_finalize>read_values");

    await openPage(page, `/?p=@job ${jobId} graph`);
    await page.getByTestId("job-graph").waitFor({ timeout: 15_000 });
    await page.waitForFunction(
      (n) => document.querySelectorAll(".gnode-COMPLETED").length === n,
      FIXED_TASKS + s.partCount,
      {
        timeout: 15_000,
      },
    );
    await shot(`graph-${s.job}`);

    await expect(page.locator(".gnode")).toHaveCount(FIXED_TASKS + s.partCount);
    await expect(page.getByTestId("group-node")).toHaveCount(groups.length);
    await expect(page.locator(".ggroup-COMPLETED")).toHaveCount(groups.length);

    const frame = await groupBox(page, s.frame);
    for (const group of s.partGroups) {
      const inner = await groupBox(page, group);
      expect(frame.x <= inner.x && inner.x + inner.width <= frame.x + frame.width).toBe(true);
      expect(frame.y <= inner.y && inner.y + inner.height <= frame.y + frame.height).toBe(true);
    }
  });
}
