// The `@registered` actions: register through the form, and run, enable /
// disable, unregister and cancel, each asking first and then returning.
import type { APIRequestContext, Page } from "@playwright/test";

import { SAMPLE_TASKS, submitJob, waitForTask } from "./api";
import { expect, openPage, test, uniq } from "./fixtures";

const SIMPLE = `${SAMPLE_TASKS}.simple_task`;

async function register(api: APIRequestContext, name: string): Promise<void> {
  const res = await api.post("/api/v0/registered-jobs", { data: { name, entrypoint: SIMPLE } });
  expect(res.ok(), await res.text()).toBe(true);
}

const prompt = (page: Page) => page.locator("#prompt");
const row = (page: Page, name: string) => page.locator("tr", { hasText: name });

// req: user_guide/ui/registered-actions
test("register form adds a registered job", async ({ page, shot }) => {
  const name = uniq("ui_registered");
  await openPage(page, "/?p=register");
  await page.getByPlaceholder("package.module.callable").fill(SIMPLE);
  await page.getByPlaceholder("(optional)").fill(name);
  await shot("register-form");
  await page.getByRole("button", { name: "Register" }).click();

  await expect(prompt(page)).toHaveValue("@registered");
  await expect(row(page, name)).toContainText(SIMPLE);
});

// req: user_guide/ui/registered-actions
test("disable and enable confirm, then return to the list", async ({ api, page }) => {
  const name = uniq("ui_toggle");
  await register(api, name);

  await openPage(page, `/?p=disable ${name}`);
  await expect(page.getByRole("heading", { name: `Disable ${name}?` })).toBeVisible();
  await page.getByRole("button", { name: "Disable", exact: true }).click();
  await expect(prompt(page)).toHaveValue("@registered");
  await expect(row(page, name)).toContainText("disabled");

  await openPage(page, `/?p=enable ${name}`);
  await page.getByRole("button", { name: "Enable", exact: true }).click();
  await expect(prompt(page)).toHaveValue("@registered");
  await expect(row(page, name)).toContainText("enabled");
});

// req: user_guide/ui/registered-actions
test("run confirms, then opens the new job", async ({ api, page }) => {
  const name = uniq("ui_run");
  await register(api, name);

  await openPage(page, `/?p=run ${name}`);
  await page.getByRole("button", { name: "Run job" }).click();
  await expect(prompt(page)).toHaveValue(/^@job \d+$/);
  await expect(page.getByText(name).first()).toBeVisible();
});

// req: user_guide/ui/registered-actions
test("run with ? edits params first", async ({ api, page }) => {
  const name = uniq("ui_run_form");
  await register(api, name);

  await openPage(page, `/?p=run ${name} ?`);
  const kwargs = page.locator("textarea");
  await kwargs.fill("{not json");
  await page.getByRole("button", { name: "Run job" }).click();
  await expect(page.locator(".toast", { hasText: "kwargs is not valid JSON" })).toBeVisible();
  await expect(prompt(page)).toHaveValue(`run ${name} ?`);

  await kwargs.fill("{}");
  await page.getByRole("button", { name: "Run job" }).click();
  await expect(prompt(page)).toHaveValue(/^@job \d+$/);
});

// req: user_guide/ui/registered-actions
test("unregister confirms; past runs survive", async ({ api, page }) => {
  const name = uniq("ui_unregister");
  const jobId = await submitJob(api, SIMPLE, { name });

  await openPage(page, `/?p=unregister ${name}`);
  await page.getByRole("button", { name: "Unregister" }).click();
  await expect(prompt(page)).toHaveValue("@registered");
  await expect(page.locator("table")).toBeVisible();
  await expect(row(page, name)).toHaveCount(0);

  expect((await api.get(`/api/v0/jobs/${jobId}`)).ok()).toBe(true);
});

// req: user_guide/ui/registered-actions
test("cancel confirms, then returns to the job", async ({ api, page }) => {
  const jobId = await submitJob(api, `${SAMPLE_TASKS}.slow_task`, { kwargs: { seconds: 60 } });
  await waitForTask(api, jobId, "RUNNING");

  await openPage(page, `/?p=cancel ${jobId}`);
  await page.getByRole("button", { name: "Cancel job" }).click();
  await expect(prompt(page)).toHaveValue(`@job ${jobId}`);
  await expect
    .poll(async () => (await (await api.get(`/api/v0/jobs/${jobId}`)).json()).status, { timeout: 30_000 })
    .toBe("CANCELLED");
});
