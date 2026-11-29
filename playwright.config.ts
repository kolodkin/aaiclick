// Browser e2e suite (test_e2e/web/). Component tests run through vitest's
// browser mode instead (vite.config.ts).
import path from "node:path";

import { defineConfig } from "@playwright/test";

import { COVERAGE, isLocal } from "./test_e2e/web/mode";

const PORT = Number(process.env.AAICLICK_E2E_PORT ?? 8765);
const BASE_URL = `http://127.0.0.1:${PORT}`;
const EXECUTION_WORKERS = 4;

// Set here, before webServer starts, so the server and the test workers (which
// run seed.py) share one root, and so one database.
process.env.AAICLICK_LOCAL_ROOT = path.resolve("tmp/e2e-root");
process.env.AAICLICK_SANDBOX = path.join(process.env.AAICLICK_LOCAL_ROOT, "sandbox-remote.git");

// With coverage on, every Python process records backend coverage, combined
// with the pytest data afterwards (docs/contributor/testing.md — "Coverage").
const python = (args: string) => `uv run --frozen ${COVERAGE ? "coverage run --parallel-mode" : "python"} ${args}`;
// SIGTERM, not Playwright's default SIGKILL, so coverage can save its data.
const gracefulShutdown = { signal: "SIGTERM", timeout: 10_000 } as const;

export default defineConfig({
  testDir: "test_e2e/web",
  // Files keep their order so a file-level beforeAll seed serves the tests after it.
  fullyParallel: false,
  forbidOnly: !!process.env.CI,
  // Above the longest helper wait (waitForJobCompleted, 120 s), so the helper
  // fails first, naming the job, rather than a bare test timeout.
  timeout: 150_000,
  reporter: [
    ["list"],
    ...(process.env.CI
      ? ([
          ["junit", { outputFile: "tmp/playwright-report.xml" }],
          ["html", { open: "never" }],
        ] as const)
      : []),
    // Maps the bundle's V8 coverage back to src/ through its sourcemaps; `all`
    // counts never-loaded files too, as vitest's `include: ["src/**"]` does.
    ...(COVERAGE
      ? ([
          [
            "monocart-reporter",
            {
              outputFile: "tmp/e2e-coverage/report.html",
              coverage: {
                outputDir: "tmp/e2e-coverage",
                entryFilter: (entry: { url: string }) => entry.url.includes("/assets/"),
                sourceFilter: (sourcePath: string) => sourcePath.startsWith("src/"),
                all: { dir: "src", filter: (p: string) => !/\.test\.tsx?$|\.d\.ts$/.test(p) && /\.tsx?$/.test(p) },
                // codecov: per-line hits, merged with vitest's (test_e2e/web/merge_coverage.mjs).
                reports: ["v8", "console-summary", "markdown-summary", "codecov"],
              },
            },
          ],
        ] as const)
      : []),
  ],
  // A failure keeps its last frame, so a CI-only failure can be read from the artifact.
  use: { baseURL: BASE_URL, browserName: "chromium", headless: true, screenshot: "only-on-failure" },
  projects: [
    { name: "parallel", testIgnore: /live\.spec\.ts/ },
    // The live-update specs assert the absence of polling over idle windows;
    // other workers' jobs would trigger refetches, so they run alone, after.
    { name: "live", testMatch: /live\.spec\.ts/, dependencies: ["parallel"], workers: 1 },
  ],
  webServer: [
    {
      command: python(`test_e2e/web/serve.py --port ${PORT}`),
      url: `${BASE_URL}/health`,
      // First boot runs setup(): schema creation plus a chdb cold start.
      timeout: 120_000,
      // Never attach to a stranger on the port: it would serve another database.
      reuseExistingServer: false,
      stdout: "ignore",
      stderr: "pipe",
      gracefulShutdown,
    },
    // Local mode runs both workers inside the server; distributed mode runs
    // them as separate processes, as in production. One execution worker runs
    // one task at a time, so several keep parallel tests' jobs from queueing.
    ...(!isLocal
      ? [
          ...Array.from({ length: EXECUTION_WORKERS }, () => python("-m aaiclick execution-worker start")),
          // Job rows reach COMPLETED on this poll; the default 10 s would dominate.
          python("-m aaiclick background start --poll-interval 1"),
        ].map((command) => ({ command, stdout: "ignore" as const, stderr: "pipe" as const, gracefulShutdown }))
      : []),
  ],
});
