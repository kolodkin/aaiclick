/**
 * The sandbox page: submit a file, see its row, and the inline error for a bad
 * file. `serve.py` points `AAICLICK_SANDBOX` at an empty bare repo, so a
 * submission really commits; the background worker may already have moved the
 * row on by the time it renders.
 */
import { waitForSandboxSettled } from "./api";
import { expect, openPage, spaBuilt, test, uniq } from "./fixtures";

test.skip(!spaBuilt, "SPA build missing; run `npm run build`");

// req: user_guide/sandbox/sandbox-command
test("sandbox command hidden when disabled", async ({ page }) => {
  await page.route("**/api/v0/sandbox/config", (route) => route.fulfill({ json: { enabled: false, remote: null } }));
  await openPage(page, "/");
  await page.locator(".cmd-list").first().waitFor();
  await expect(page.locator(".cmd code", { hasText: "@sandbox" })).toHaveCount(0);
});

// req: user_guide/sandbox/sandbox-command
test("sandbox command shown when enabled", async ({ page }) => {
  await openPage(page, "/");
  await page.locator(".cmd code", { hasText: "@sandbox" }).waitFor();
});

// req: user_guide/sandbox/any-user-submits, user_guide/sandbox/submission-lifecycle
test("submit shows row with sha", async ({ page, api, shot }) => {
  const name = uniq("hello");
  await openPage(page, "/?p=%40sandbox");
  await page.fill("#sandbox-name", name);
  await page.click("#sandbox-submit");
  // Other workers submit too: pick this test's row by name, not position.
  const row = page.locator("tr[data-sandbox-id]", { hasText: name });
  await row.waitFor();
  await expect(row.locator("td.sha")).toHaveText(/^[0-9a-f]{7}$/);
  // Any status: the background worker may already have picked the row up.
  expect(["pending", "running", "submitted", "failed"]).toContain(await row.locator("td.status").innerText());
  await shot("sandbox-submitted");
  await waitForSandboxSettled(api);
});

test("syntax error renders inline", async ({ page }) => {
  await openPage(page, "/?p=%40sandbox");
  await page.fill("#sandbox-name", uniq("bad"));
  await page.fill("#sandbox-source", "def a(:");
  await page.click("#sandbox-submit");
  await expect(page.locator(".err")).toContainText("line 1");
});
