// The viewer modes (`@data`, `@dashboard`) and the job/task Data tabs.
//
// The `orders` object, the `sales` dashboard and the jobs below come from
// `seed.py viewer`, which `serve.py` runs before the server starts. No other
// spec creates jobs under these names, so "latest by name" stays this seed's.
import { expect, isLocal, openPage, test } from "./fixtures";

test.skip(!isLocal, "the viewer seed runs through chdb (local mode)");

const OBJECTS_JOB = "viewer_objects_job";
const WIDE_JOB = "wide_pipeline";

const decoded = (url: URL) => decodeURIComponent(url.search.replace(/\+/g, " "));

// req: user_guide/interfaces/ui/data-view
test("data lists and previews object", async ({ page }) => {
  await openPage(page, "/?p=@data");
  const row = page.getByTestId("objects-table").getByText("orders", { exact: true });
  await row.waitFor({ timeout: 15_000 });
  // Persistent objects only: a job's objects are on its own page.
  await expect(page.getByTestId("objects-table").locator("tr", { hasText: "raw_sales" })).toHaveCount(0);
  await row.click();
  await page.waitForURL(/orders/);
  const rows = page.getByTestId("object-rows");
  await rows.waitFor({ timeout: 15_000 });
  await expect(rows.locator("tbody tr")).toHaveCount(3);
});

// req: user_guide/interfaces/ui/data-view
test("object view orders and pages", async ({ page, shot }) => {
  await openPage(page, "/?p=@data orders");
  const out = page.getByTestId("object-rows");
  await out.waitFor({ timeout: 15_000 });
  await page.getByTestId("orderby-menu").click();
  await page.locator("[data-testid=orderby-add][data-col=amount]").click();
  await page.getByTestId("orderby-dir").click();
  const first = out.locator("tbody tr").first();
  await expect(first).toContainText("30");
  await page.getByTestId("fields-menu").click();
  await page.locator("[data-testid=field-toggle][data-col=name]").click();
  await expect(out.locator("thead th")).toHaveCount(2);
  await shot("data-object-fields");
  const limit = page.getByTestId("object-limit");
  await limit.fill("1");
  await limit.press("Enter");
  await expect(out.locator("tbody tr")).toHaveCount(1);
  await page.getByTestId("object-next").click();
  await expect(page.getByTestId("object-offset")).toHaveText("offset 1");
  await expect(first).toContainText("20");
});

// req: user_guide/interfaces/ui/dashboard, user_guide/dashboards/dashboard-html, user_guide/dashboards/dashboard-params
test("dashboard renders saved dashboard", async ({ page, shot }) => {
  await openPage(page, "/?p=@dashboard sales");
  // The frame is sandboxed without allow-same-origin, so its document is not
  // reachable from the page; assert through Playwright's frame locator.
  const frame = page.frameLocator("[data-testid='dashboard-frame']");
  const title = frame.locator("#title");
  // `min` opens on its first option (15): two of the three orders pass.
  await expect(title).toHaveText("rows:2", { timeout: 15_000 });
  // The page asks for a re-run through setParams; the frame is not reloaded.
  await frame.locator("#raise").click();
  await expect(title).toHaveText("rows:1", { timeout: 15_000 });
  await shot("dashboard-params");
});

// req: user_guide/interfaces/ui/data-view
test("job data tab opens object", async ({ page, shot }) => {
  await openPage(page, `/?p=@job ${OBJECTS_JOB}`);
  await page.getByTestId("job-data-tab").click();
  await page.waitForURL((url) => decoded(url).includes(" data"));
  const table = page.getByTestId("objects-table");
  await expect(table.locator("tr", { hasText: "extract.limit" })).toHaveCount(1);
  await shot("job-data-tab");
  await table.locator("tr", { hasText: "raw_sales" }).click();
  await page.waitForURL(/raw_sales/);
  await page.getByTestId("object-rows").waitFor({ timeout: 15_000 });
  // Still the job page: its header and tabs stay around the object.
  await expect(page.locator("h2").first()).toContainText(OBJECTS_JOB);
  await shot("job-data-object");
  await page.locator(".chip", { hasText: "←" }).last().click();
  await page.waitForURL((url) => decoded(url).endsWith(" data"));
  await expect(table.locator("tr", { hasText: "raw_sales" })).toHaveCount(1);
  // Leaving the tab stays on this run: a name would resolve to the latest one.
  const jobId = decoded(new URL(page.url())).split("@job ")[1].split(" ")[0];
  await page.locator(".chip", { hasText: "Table" }).click();
  await page.waitForURL((url) => decoded(url).endsWith(`@job ${jobId}`), { timeout: 5_000 });
});

// req: user_guide/interfaces/ui/ids-in-links-names-when-typed
test("job opened by name keeps its header on a tab click", async ({ page }) => {
  // Tabs link by id; the run a name resolved to is already loaded, so the page must not blank.
  await openPage(page, `/?p=@job ${OBJECTS_JOB}`);
  const header = page.locator("h2", { hasText: OBJECTS_JOB });
  await header.waitFor({ timeout: 15_000 });

  // Hold the by-id job fetch (not the listing behind the Data tab) until the header is checked.
  await page.route(/\/api\/v0\/jobs\/\d+$/, () => {});
  await page.getByTestId("job-data-tab").click();
  await page.waitForURL((url) => decoded(url).endsWith(" data"));
  await expect(header).toBeVisible({ timeout: 1_500 });
  await page.unrouteAll({ behavior: "ignoreErrors" });
});

test("task data tab", async ({ page, shot }) => {
  await page.setViewportSize({ width: 412, height: 900 });
  await openPage(page, `/?p=@job ${OBJECTS_JOB}`);
  await page.getByText("extract", { exact: true }).click();
  await page.waitForURL((url) => decoded(url).includes("@task"));
  await page.getByTestId("task-data-tab").click();
  const rows = page.getByTestId("objects-table").locator("tbody tr");
  // Only this task's input and result: no objects, no other task's rows, no filter chips.
  await expect(rows).toHaveCount(2);
  await expect(rows.filter({ hasText: "extract.limit" })).toContainText("1000");
  await expect(rows.filter({ hasText: "extract.result" })).toHaveCount(1);
  await expect(page.getByTestId("filter-chip-all")).toHaveCount(0);
  await shot("task-data-tab-phone");
  await rows.filter({ hasText: "extract.limit" }).click();
  await page.getByTestId("value-view").getByTestId("object-rows").waitFor({ timeout: 15_000 });
});

// req: user_guide/interfaces/ui/ids-in-links-names-when-typed
test("typed names open the latest job and task", async ({ page }) => {
  await openPage(page, `/?p=@job ${OBJECTS_JOB} task extract`);
  await expect(page.locator("h2").first()).toContainText("extract");
  // The task page itself links by id.
  await page.getByTestId("task-data-tab").click();
  await page.waitForURL((url) => decoded(url).includes("@task "));
  await expect(page.getByTestId("objects-table").locator("tbody tr")).toHaveCount(2);
  await openPage(page, `/?p=@job ${OBJECTS_JOB} task no_such_task`);
  await expect(page.getByText("Task not found")).toBeVisible();
});

test("task data tab without values", async ({ page }) => {
  await openPage(page, `/?p=@job ${OBJECTS_JOB}`);
  await page.getByText("validate", { exact: true }).click();
  await page.waitForURL((url) => decoded(url).includes("@task"));
  await page.getByTestId("task-data-tab").click();
  await expect(page.getByText("No inputs or result")).toBeVisible();
});

// req: user_guide/interfaces/ui/job-detail
test("wide job table and graph", async ({ page, shot }) => {
  await openPage(page, `/?p=@job ${WIDE_JOB}`);
  await page.getByText("part_000", { exact: true }).waitFor({ timeout: 15_000 });
  await shot("job-table-100-tasks");
  await openPage(page, `/?p=@job ${WIDE_JOB} graph`);
  // The canvas renders only on-screen nodes, so wait on the hub, not a count.
  await page.locator(".gnode", { hasText: "fan_out" }).waitFor({ timeout: 15_000 });
  await shot("job-graph-100-tasks");
});

// req: user_guide/interfaces/ui/data-view
test("data job lists and opens task value", async ({ page, shot }) => {
  await openPage(page, `/?p=@job ${OBJECTS_JOB} data`);
  const table = page.getByTestId("objects-table");
  // The job's own kwargs lead the list.
  await expect(table.locator("tbody tr").first()).toContainText(`${OBJECTS_JOB}.day`);
  const valueRow = table.locator("tr", { hasText: "extract.limit" });
  await expect(valueRow).toContainText("value");
  await expect(valueRow).toContainText("1000");
  const refRow = table.locator("tr", { hasText: "load.df" });
  await expect(refRow).toContainText("task");
  await expect(refRow).toContainText("extract.result");
  await shot("data-task-values");

  const rows = table.locator("tbody tr");
  await page.getByTestId("filter-chip-job").click();
  await expect(rows).toHaveCount(2);
  await expect(rows.last()).toContainText(`${OBJECTS_JOB}.result`);
  await page.getByTestId("filter-chip-tasks").click();
  await expect(rows).toHaveCount(3);
  await expect(valueRow).toHaveCount(1);
  await page.getByTestId("filter-chip-objects").click();
  await expect(valueRow).toHaveCount(0);
  await expect(table.locator("tr", { hasText: "raw_sales" })).toHaveCount(1);
  await page.getByTestId("filter-chip-all").click();

  // A ref's link follows it to the producing task's result.
  await refRow.getByRole("button").click();
  const view = page.getByTestId("value-view");
  await expect(view).toContainText("extract.result");
  await expect(view.getByTestId("object-rows")).toContainText("rows");
  await shot("data-task-value");
});

test("data task values on phone", async ({ page, shot }) => {
  await page.setViewportSize({ width: 412, height: 900 });
  await openPage(page, `/?p=@job ${OBJECTS_JOB} data`);
  const table = page.getByTestId("objects-table");
  await table.locator("tr", { hasText: "extract.limit" }).waitFor({ timeout: 15_000 });
  const pageWidth = () => page.evaluate(() => document.documentElement.scrollWidth);
  // The wide table scrolls inside its own container; the page itself must not.
  expect(await pageWidth()).toBeLessThanOrEqual(412);
  // No room for the Value / Target column: the value sits under the name.
  const under = table.locator("tr", { hasText: "extract.limit" }).locator(".value-under");
  await expect(under).toBeVisible();
  await expect(under).toHaveText("1000");
  await expect(table.locator("th.col-value")).toBeHidden();
  await table.scrollIntoViewIfNeeded();
  await shot("data-task-values-phone");
  await table.locator("tr", { hasText: "extract.limit" }).click();
  await page.getByTestId("value-view").getByTestId("object-rows").waitFor({ timeout: 15_000 });
  expect(await pageWidth()).toBeLessThanOrEqual(412);
  await shot("data-task-value-phone");
});
