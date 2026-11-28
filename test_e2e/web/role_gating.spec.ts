/**
 * Admin-only gating of mutating UI controls.
 *
 * Viewers get the controls disabled with an explanatory tooltip rather than
 * hidden — see `src/components/AdminButton.tsx` and the role matrix in
 * `docs/designs/auth.md`.
 *
 * The role probe (`/auth/me`) and the list call are stubbed, and every other
 * API call is aborted, so the assertions are about the SPA's gating alone and
 * hold in either backend mode: local mode would otherwise always report the
 * synthetic admin, and in distributed mode any unstubbed call (the shell's
 * `/events` and `/sandbox/config`) carries no token, 401s, and drops the
 * stubbed session to the login screen mid-test.
 */
import type { Page } from "@playwright/test";

import { expect, openPage, spaBuilt, test } from "./fixtures";

test.skip(!spaBuilt, "SPA build missing; run `npm run build`");

const REGISTERED_JOB = {
  id: "1",
  name: "nightly_report",
  entrypoint: "jobs.report.build",
  enabled: true,
  schedule: null,
  next_run_at: null,
  created_at: "2026-01-01T00:00:00Z",
};

/** Serve a fixed principal and one registered job, whatever the backend.
 * `userId = null` mimics local mode's synthetic admin, which has no user row. */
async function stubSession(page: Page, role: string, userId: number | null = 1): Promise<void> {
  const me = { id: userId, username: userId === null ? null : `${role}_user`, role, mfa_enabled: false };
  // Registered first so the stubs below take precedence (Playwright runs the
  // last-registered matching route). An aborted call fails as a network error,
  // which the SPA tolerates; a 401 would sign the stubbed session out.
  await page.route("**/api/v0/**", (route) => route.abort());
  await page.route("**/api/v0/auth/me", (route) => route.fulfill({ json: me }));
  await page.route("**/api/v0/registered-jobs*", (route) =>
    route.fulfill({ json: { items: [REGISTERED_JOB], total: 1 } }),
  );
}

async function openRegistered(page: Page, role: string): Promise<void> {
  await stubSession(page, role);
  await openPage(page, "/?p=@registered");
  await page.locator("table").waitFor();
}

const MUTATING = ["+ Register new job", "Run", "Run…"];

// req: user_guide/ui/role-gated-controls
test("viewer sees mutating controls disabled", async ({ page, shot }) => {
  await openRegistered(page, "viewer");
  await shot("registered-viewer");

  for (const name of MUTATING) {
    const button = page.getByRole("button", { name, exact: true }).first();
    await expect(button, `${name} should be disabled for a viewer`).toBeDisabled();
    expect(await button.getAttribute("title"), `${name} needs an explanatory tooltip`).toContain("admin role");
  }
  await expect(page.locator("button.toggle").first()).toBeDisabled();
});

// req: user_guide/ui/role-gated-controls
test("admin sees mutating controls enabled", async ({ page, shot }) => {
  // The gate must not leak onto admins — this is what would catch an inverted
  // condition that disables the controls for everyone.
  await openRegistered(page, "admin");
  await shot("registered-admin");

  for (const name of MUTATING) {
    await expect(page.getByRole("button", { name, exact: true }).first()).toBeEnabled();
  }
  await expect(page.locator("button.toggle").first()).toBeEnabled();
});

for (const [mode, userId, disabled] of [
  ["local", null, true],
  ["distributed", 1, false],
] as const) {
  // req: user_guide/ui/home
  test(`home account groups gated by mode: ${mode}`, async ({ page, shot }) => {
    // Account and Administration need real users, so local mode greys them out.
    await stubSession(page, "admin", userId);
    await page.setViewportSize({ width: 1280, height: 1300 });
    await openPage(page, "/");
    await page.locator(".cmd-list").first().waitFor();
    await shot(`home-${mode}`);

    for (const code of ["@account", "@tokens", "@users", "@audit"]) {
      await expect(page.locator(".cmd", { hasText: code }), code).toHaveAttribute("aria-disabled", String(disabled));
    }
    await expect(page.getByText("(Distributed mode only)")).toHaveCount(disabled ? 2 : 0);
  });
}
