// The job graph view, driven by the seeded multi-state graph from `seed.py`.
import type { Locator, Page } from "@playwright/test";

import { DEFAULT_TASKS, jobGraph, seedGraphJob, type TaskState } from "./api";
import { expect, openPage, spaBuilt, test } from "./fixtures";

test.skip(!spaBuilt, "SPA build missing; run `npm run build`");

// Every status the graph can render, and the node class each one produces.
const EXPECTED_STATUSES = ["COMPLETED", "RUNNING", "FAILED", "UPSTREAM_FAILED", "CANCELLED", "PENDING"];

const NODE_COUNT = 9;
// `inject_build_tasks` fans a build out to everything sharing its image, so the
// seed has 8 pipeline edges plus 8 build dependencies. Those 8 collapse into
// per-node badges, save the one into the pipeline root.
const PIPELINE_EDGE_COUNT = 8;
const BUILD_GATED_COUNT = 8;
// One build edge into the pipeline root (`extract`) is always drawn solid so
// the build stays attached; the other 7 are dashed and behind the toggle.
const ROOT_BUILD_EDGE_COUNT = 1;
const COLLAPSED_BUILD_EDGE_COUNT = BUILD_GATED_COUNT - ROOT_BUILD_EDGE_COUNT;

let seededJobId: string;
let allGreenJobId: string;

test.beforeAll(() => {
  seededJobId = seedGraphJob("graph_ui_demo");
  // A completed job whose every task finished, shared by the settled-state tests.
  const allGreen: Record<string, TaskState> = Object.fromEntries(
    DEFAULT_TASKS.map((name) => [name, { status: "COMPLETED", started_offset_s: 0, completed_offset_s: 30 }]),
  );
  allGreenJobId = seedGraphJob("graph_ui_all_green", { states: allGreen, jobStatus: "COMPLETED" });
});

async function waitForCount(page: Page, selector: string, count: number): Promise<void> {
  await page.waitForFunction(
    ([sel, n]) => document.querySelectorAll(sel as string).length === n,
    [selector, count] as const,
    { timeout: 15_000 },
  );
}

/** Open a job's graph view and wait until every node has rendered. */
async function openGraph(page: Page, jobId: string, nodeCount = NODE_COUNT): Promise<void> {
  await openPage(page, `/?p=@job ${jobId} graph`);
  await page.getByTestId("job-graph").waitFor({ timeout: 15_000 });
  await waitForCount(page, ".gnode", nodeCount);
}

async function box(locator: Locator) {
  const b = await locator.boundingBox();
  expect(b).not.toBeNull();
  return b!;
}

type Box = { x: number; y: number; width: number; height: number };

function contains(outer: Box, inner: Box): boolean {
  return (
    outer.x <= inner.x &&
    outer.y <= inner.y &&
    inner.x + inner.width <= outer.x + outer.width &&
    inner.y + inner.height <= outer.y + outer.height
  );
}

test.describe("seeded graph", () => {
  test.beforeEach(async ({ page }) => openGraph(page, seededJobId));

  // req: user_guide/ui/job-graph
  test("renders every task and edge", async ({ page, shot }) => {
    // The build's 8 dependencies collapse into badges, except the one into the
    // pipeline root which is kept so the build is not left floating.
    await shot("graph-seeded");
    await expect(page.locator(".gnode")).toHaveCount(NODE_COUNT);
    await expect(page.locator(".react-flow__edge")).toHaveCount(PIPELINE_EDGE_COUNT + ROOT_BUILD_EDGE_COUNT);
  });

  for (const status of EXPECTED_STATUSES) {
    // req: user_guide/ui/job-graph
    test(`colors status ${status}`, async ({ page }) => {
      // Each task status renders its own node class, so colours are distinct.
      expect(await page.locator(`.gnode-${status}`).count()).toBeGreaterThanOrEqual(1);
    });
  }

  // req: user_guide/ui/job-graph
  test("build dependencies render as badges, not edges", async ({ page }) => {
    // The build gates every other task, shown once per node rather than as
    // N-1 edges crossing the canvas.
    await expect(page.locator(".gnode-build")).toHaveCount(1);
    await expect(page.getByTestId("build-gate")).toHaveCount(BUILD_GATED_COUNT);
    // The root edge is drawn solid — backbone, not overlay — so nothing is
    // dashed until the extras are revealed.
    await expect(page.locator(".react-flow__edge.gedge-build")).toHaveCount(0);
    await expect(page.locator(".react-flow__edge")).toHaveCount(PIPELINE_EDGE_COUNT + ROOT_BUILD_EDGE_COUNT);
    // The build task itself carries no badge; it is the build.
    await expect(page.locator(".gnode-build").getByTestId("build-gate")).toHaveCount(0);
  });

  // req: user_guide/ui/job-graph
  test("build edges toggle reveals every dependency", async ({ page, shot }) => {
    // The full fan is available on demand, and toggling it must not move a
    // node — layout is computed from every edge, drawn or not.
    const toggle = page.getByTestId("build-edges-toggle");
    await expect(toggle).toBeVisible();
    await expect(toggle).toContainText(String(COLLAPSED_BUILD_EDGE_COUNT));
    const before = await box(page.locator(".gnode").first());

    await toggle.click();
    await waitForCount(page, ".react-flow__edge.gedge-build", COLLAPSED_BUILD_EDGE_COUNT);
    await shot("graph-build-edges-expanded");

    await expect(page.locator(".react-flow__edge")).toHaveCount(PIPELINE_EDGE_COUNT + BUILD_GATED_COUNT);
    expect(await box(page.locator(".gnode").first())).toEqual(before);

    await toggle.click();
    await waitForCount(page, ".react-flow__edge.gedge-build", 0);
  });

  test("clicking a build badge opens the build task", async ({ page, api }) => {
    // The badge is the way into the build's own detail and logs.
    const graph = await jobGraph(api, seededJobId);
    const buildId = graph.nodes.find((n) => n.is_image_build)!.id;

    await page.getByTestId("build-gate").first().click();
    await expect(page.locator("#prompt")).toHaveValue(`@task ${buildId}`);
  });

  // req: user_guide/ui/job-graph
  test("group dependencies draw one edge into and out of the frame", async ({ page, api }) => {
    // `extract >> group` and `group >> report` are one edge each, on the
    // container — not one per member — while layout still sees every member.
    const graph = await jobGraph(api, seededJobId);
    const byId = Object.fromEntries(graph.nodes.map((n) => [n.id, n.name]));
    const pairs = (es: { source_id: string; target_id: string }[]) =>
      es.map((e) => `${byId[e.source_id]}>${byId[e.target_id]}`);
    const edges = pairs(graph.edges);
    const layout = pairs(graph.layout_edges);

    expect(edges).toEqual(expect.arrayContaining(["extract>transforms", "transforms>report"]));
    expect(edges).not.toContain("extract>transform_b");
    expect(edges).not.toContain("transform_a>report");
    expect(layout).toEqual(
      expect.arrayContaining(["extract>transform_a", "extract>transform_b", "transform_a>report"]),
    );

    const groupId = graph.nodes.find((n) => n.name === "transforms")!.id;
    await expect(page.locator(`.react-flow__edge[data-id$='>${groupId}']`)).toHaveCount(1);
    await expect(page.locator(`.react-flow__edge[data-id^='${groupId}>']`)).toHaveCount(1);
  });

  // req: user_guide/ui/job-graph
  test("clicking a node navigates to the task", async ({ page }) => {
    // Clicking a node sets the prompt to that task's route.
    await page.locator(".gnode").first().click();
    await expect(page.locator("#prompt")).toHaveValue(/^@task /);
  });

  // req: user_guide/ui/job-graph
  test("group renders as a container around its members", async ({ page }) => {
    // The `transforms` group is drawn as one frame enclosing exactly its two
    // member tasks, with the rest of the pipeline outside it.
    const containers = page.getByTestId("group-node");
    await expect(containers).toHaveCount(1);
    const frame = await box(containers.first());
    await expect(containers.first()).toContainText("transforms");

    const inside: string[] = [];
    for (const name of DEFAULT_TASKS) {
      if (contains(frame, await box(page.locator(".gnode", { hasText: name })))) inside.push(name);
    }
    expect(inside.sort()).toEqual(["transform_a", "transform_b"]);

    // The header must sit clear of the members, not overlap the first one.
    const head = await box(containers.first().locator(".ggroup-head"));
    const memberTops = await Promise.all(
      inside.map(async (n) => (await box(page.locator(".gnode", { hasText: n }))).y),
    );
    expect(head.y + head.height).toBeLessThan(Math.min(...memberTops));
  });

  // req: user_guide/ui/job-graph
  test("group status is rolled up from its members", async ({ page }) => {
    // `transform_a` is done and `transform_b` is running, so the frame reads
    // RUNNING: activity outranks outcome.
    await expect(page.locator(".ggroup-RUNNING")).toHaveCount(1);
    await expect(page.getByTestId("group-node").first()).toContainText("RUNNING");
  });

  // req: user_guide/ui/job-graph
  test("clicking a group does not navigate", async ({ page }) => {
    // Only tasks have a detail view; the frame is a visual grouping.
    const before = await page.inputValue("#prompt");
    await page
      .getByTestId("group-node")
      .first()
      .click({ position: { x: 4, y: 4 } });
    await page.waitForTimeout(300);
    expect(await page.inputValue("#prompt")).toBe(before);
  });
});

test("build badge reflects build status", async ({ page, shot }) => {
  // The badge is coloured by the build's own status, so a stalled or failed
  // build is visible from any task it blocks.
  const jobId = seedGraphJob("graph_ui_building", {
    states: { build_image: { status: "RUNNING", started_offset_s: 0 } },
  });
  await openGraph(page, jobId);
  await waitForCount(page, ".gnode-buildgate-RUNNING", BUILD_GATED_COUNT);
  await shot("graph-build-running");

  await expect(page.locator(".gnode-buildgate-RUNNING")).toHaveCount(BUILD_GATED_COUNT);
  // Collapsed by default regardless of build state.
  await expect(page.locator(".react-flow__edge.gedge-build")).toHaveCount(0);
});

test("group status settles once members finish", async ({ page, shot }) => {
  await openGraph(page, allGreenJobId);
  await page.locator(".ggroup-COMPLETED").waitFor({ timeout: 15_000 });
  await shot("graph-all-completed");
  await expect(page.locator(".ggroup-RUNNING")).toHaveCount(0);
});

// req: user_guide/ui/job-detail
test("toggle switches between table and graph", async ({ page, shot }) => {
  // The Table/Graph chips move the prompt between the two views.
  await openPage(page, `/?p=@job ${seededJobId}`);
  await page.locator("table").waitFor();
  await expect(page.getByTestId("job-graph")).toHaveCount(0);
  await shot("job-table");

  await page.getByText("Graph", { exact: true }).click();
  await page.getByTestId("job-graph").waitFor({ timeout: 15_000 });
  await shot("job-graph-toggled");
  await expect(page.locator("#prompt")).toHaveValue(/ graph$/);
});

test("seed accepts custom states", async ({ page }) => {
  // A caller-supplied state map overrides the defaults, so a UI test can stage
  // any scenario without a second fixture graph.
  await openGraph(page, allGreenJobId);
  await waitForCount(page, ".gnode-COMPLETED", NODE_COUNT);
  await expect(page.locator(".gnode-COMPLETED")).toHaveCount(NODE_COUNT);
  await expect(page.locator(".gnode-FAILED")).toHaveCount(0);
});
