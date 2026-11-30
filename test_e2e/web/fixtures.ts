// Shared fixtures for the browser e2e suite: the authenticated API client,
// curated screenshots, and SPA navigation.
import { randomBytes } from "node:crypto";
import { existsSync } from "node:fs";
import path from "node:path";

import { test as base, expect, type APIRequestContext, type Page } from "@playwright/test";
import { addCoverageReport } from "monocart-reporter";

import { COVERAGE, isLocal } from "./mode";

export { isLocal };
const SPA_BUILT = existsSync("aaiclick/server/static/index.html");

// Distributed mode enforces auth; the server seeds this admin on startup from
// the same env vars. Local mode has no auth, so nothing logs in.
const ADMIN_USER = process.env.AAICLICK_ADMIN_USERNAME ?? "admin";
const ADMIN_PASS = process.env.AAICLICK_ADMIN_PASSWORD ?? "admin";
const SHOTS = path.resolve("test-results/shots");

/** A name unique to this run, so tests sharing one server only see their own rows. */
export function uniq(base: string): string {
  return `${base}_${randomBytes(4).toString("hex")}`;
}

/** Navigate, wait for the SPA shell, and log in through the form if the server asks. */
export async function openPage(page: Page, url: string): Promise<void> {
  await page.goto(url);
  await page.locator("#root").waitFor({ state: "attached" });
  await loginIfNeeded(page);
}

/** Log in through the SPA form when auth is enforced; a no-op once the prompt shows. */
export async function loginIfNeeded(page: Page): Promise<void> {
  await page.locator("#login-username, #prompt").first().waitFor();
  if (await page.locator("#login-username").count()) {
    await page.fill("#login-username", ADMIN_USER);
    await page.fill("#login-password", ADMIN_PASS);
    await page.click("#login-submit");
    await page.locator("#prompt").waitFor();
  }
}

type TestFixtures = { shot: (name: string) => Promise<void>; spaBuilt: void };
type WorkerFixtures = { api: APIRequestContext; shotCounter: { next: number } };

export const test = base.extend<TestFixtures, WorkerFixtures>({
  // With coverage on, records the SPA's V8 coverage for the monocart reporter.
  page: async ({ page }, use, testInfo) => {
    if (!COVERAGE) return use(page);
    await page.coverage.startJSCoverage({ resetOnNavigation: false });
    await use(page);
    await addCoverageReport(await page.coverage.stopJSCoverage(), testInfo);
  },
  // Every spec drives the built SPA (CI builds it first; `npm run build` locally).
  spaBuilt: [
    async ({}, use, testInfo) => {
      testInfo.skip(!SPA_BUILT, "SPA build missing; run `npm run build`");
      await use();
    },
    { auto: true },
  ],
  api: [
    async ({ playwright }, use, workerInfo) => {
      const baseURL = workerInfo.project.use.baseURL;
      let headers: Record<string, string> = {};
      if (!isLocal) {
        const login = await playwright.request.newContext({ baseURL });
        const res = await login.post("/api/v0/auth/login", { data: { username: ADMIN_USER, password: ADMIN_PASS } });
        expect(res.ok(), `admin login failed: ${res.status()} ${await res.text()}`).toBe(true);
        headers = { Authorization: `Bearer ${(await res.json()).access_token}` };
        await login.dispose();
      }
      const api = await playwright.request.newContext({ baseURL, extraHTTPHeaders: headers });
      await use(api);
      await api.dispose();
    },
    { scope: "worker" },
  ],
  shotCounter: [async ({}, use) => use({ next: 1 }), { scope: "worker" }],
  // Full-page PNG to test-results/shots/w<worker>-<NN>-<name>.png: NN sorts in
  // the order taken, the worker prefix keeps workers from overwriting each other.
  shot: async ({ page, shotCounter }, use, testInfo) => {
    await use(async (name) => {
      const nn = String(shotCounter.next++).padStart(2, "0");
      const file = path.join(SHOTS, `w${testInfo.workerIndex}-${nn}-${name}.png`);
      await page.screenshot({ path: file, fullPage: true });
    });
  },
});

export { expect };
