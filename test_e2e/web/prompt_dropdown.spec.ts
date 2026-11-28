// Prompt dropdown: argument values listed under the prompt, view waits for a pick.
import { DEFAULT_TASKS, seedGraphJob, type TaskState } from "./api";
import { expect, loginIfNeeded, openPage, spaBuilt, test } from "./fixtures";

test.skip(!spaBuilt, "SPA build missing; run `npm run build`");

const ROWS = "#prompt-dropdown [role=option]";

// Already finished, so no worker picks them up: in distributed mode 50+
// runnable jobs would starve other tests' tasks.
const DONE: Record<string, TaskState> = Object.fromEntries(
  DEFAULT_TASKS.map((name) => [name, { status: "COMPLETED", started_offset_s: 0, completed_offset_s: 1 }]),
);

test.beforeAll(() => {
  // More tasks than one dropdown page (50), so scrolling has a second page to
  // load. Other specs' tasks only add to the count, which is all these need.
  for (let i = 0; i < 7; i++) seedGraphJob(`dropdown_${i}`, { states: DONE, jobStatus: "COMPLETED" });
});

const loadedMoreThanOnePage = (rows: string) => document.querySelectorAll(rows).length > 50;

// req: user_guide/ui/prompt-dropdown
test("typing @task lists tasks without switching view", async ({ page, shot }) => {
  await openPage(page, "/?p=@jobs");
  await page.getByText("Jobs").first().waitFor();

  await page.fill("#prompt", "@task ");

  await page.locator(ROWS).first().waitFor();
  expect(page.url()).toMatch(/p=(%40|@)jobs/);
  await expect(page.locator("h2", { hasText: "Jobs" })).toBeVisible();
  await shot("dropdown-tasks");
});

// req: user_guide/ui/prompt-dropdown
test("scrolling loads the next page", async ({ page }) => {
  await openPage(page, "/");
  await page.fill("#prompt", "@task ");
  await page.locator(ROWS).first().waitFor();
  await expect(page.locator(ROWS)).toHaveCount(50);

  await page.locator(ROWS).last().scrollIntoViewIfNeeded();

  await page.waitForFunction(loadedMoreThanOnePage, ROWS);
});

// req: user_guide/ui/prompt-dropdown
test("picking a row commits and routes", async ({ page, shot }) => {
  await openPage(page, "/");
  await page.fill("#prompt", "@task ");
  const first = page.locator(ROWS).first();
  await first.waitFor();

  await first.click();

  await page.waitForURL(/(%40|@)task/);
  await expect(page.locator("#prompt")).toHaveValue(/^@task /);
  await expect(page.locator("#prompt-dropdown")).toHaveCount(0);
  await shot("dropdown-picked-task");
});

test("no matches", async ({ page, shot }) => {
  await openPage(page, "/");
  await page.fill("#prompt", "@task zz_no_such_task_zz");
  await page.locator("#prompt-dropdown").getByText("no matches").waitFor();
  await shot("dropdown-no-matches");
});

// req: user_guide/ui/prompt-dropdown
test("escape resets the draft", async ({ page }) => {
  await openPage(page, "/?p=@jobs");
  await page.fill("#prompt", "@task ");

  await page.press("#prompt", "Escape");

  await expect(page.locator("#prompt")).toHaveValue("@jobs");
  await expect(page.locator("#prompt-dropdown")).toHaveCount(0);
});

test("enter commits an unknown command", async ({ page }) => {
  await openPage(page, "/");
  await page.fill("#prompt", "@foo");

  await page.press("#prompt", "Enter");

  await page.getByText("Unknown command").waitFor();
});

// req: user_guide/ui/prompt-drives-the-view
test("back restores prompt and view", async ({ page }) => {
  await openPage(page, "/?p=@jobs");
  await page.fill("#prompt", "@registered");
  await page.waitForURL(/registered/);

  await page.goBack();

  await page.waitForURL(/jobs/);
  await loginIfNeeded(page);
  await expect(page.locator("#prompt")).toHaveValue("@jobs");
});

test("arrow keys highlight and enter picks", async ({ page, shot }) => {
  await openPage(page, "/?p=@jobs");
  await page.fill("#prompt", "@re");
  await page.locator(ROWS).first().waitFor();

  await page.press("#prompt", "ArrowDown");

  const selected = page.locator("#prompt-dropdown [aria-selected=true]");
  await selected.waitFor();
  await expect(selected).toHaveCount(1);
  await shot("dropdown-commands-highlighted");
  await page.press("#prompt", "Enter");
  await page.waitForURL(/registered/);
});

test("highlight survives the next page", async ({ page }) => {
  await openPage(page, "/");
  await page.fill("#prompt", "@task ");
  await page.locator(ROWS).first().waitFor();
  // A resting pointer over the list (where the login button was, in
  // distributed mode) must not steal the highlight as keyboard scrolling
  // slides rows under it.
  const box = (await page.locator("#prompt-dropdown").boundingBox())!;
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2 + 1);
  await page.keyboard.press("Escape");
  await page.fill("#prompt", "@task ");
  await page.locator(ROWS).first().waitFor();

  for (let i = 0; i < 50; i++) await page.keyboard.press("ArrowDown");
  try {
    await page.waitForFunction(loadedMoreThanOnePage, ROWS, { timeout: 15_000 });
  } catch (err) {
    const state = await page.evaluate((rows) => {
      const r = [...document.querySelectorAll(rows)];
      return { selected: r.findIndex((e) => e.getAttribute("aria-selected") === "true"), rows: r.length };
    }, ROWS);
    throw new Error(`next page never loaded: ${JSON.stringify(state)}`, { cause: err });
  }

  await expect(page.locator(ROWS).nth(49)).toHaveAttribute("aria-selected", "true");
});

test("mousedown on the list keeps it open", async ({ page }) => {
  await openPage(page, "/");
  await page.fill("#prompt", "@task zz_no_such_task_zz");
  const empty = page.locator("#prompt-dropdown").getByText("no matches");
  await empty.waitFor();

  await empty.click();

  await expect(page.locator("#prompt-dropdown")).toBeVisible();
});

test("recommitting the current prompt drops the draft", async ({ page }) => {
  await openPage(page, "/");
  await page.fill("#prompt", "@task half");

  await page.click("#header-home");

  await expect(page.locator("#prompt")).toHaveValue("");
});

test("open list does not poll while live updates are down", async ({ page }) => {
  await page.route("**/api/v0/events", (route) => route.abort());
  await openPage(page, "/");
  await page.fill("#prompt", "@task ");
  await page.locator(ROWS).first().waitFor();
  const taskRequests: string[] = [];
  page.on("request", (r) => {
    if (r.url().includes("/api/v0/tasks?")) taskRequests.push(r.url());
  });

  // Longer than one 2 s fallback poll period.
  await page.waitForTimeout(2500);

  expect(taskRequests).toEqual([]);
});

test("phone tap picks a task", async ({ page, shot }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await openPage(page, "/?p=@jobs");
  await page.fill("#prompt", "@task ");
  const first = page.locator(ROWS).first();
  await first.waitFor();
  await shot("dropdown-phone");

  await first.click();

  await page.waitForURL(/(%40|@)task/);
  await shot("dropdown-phone-picked");
});
