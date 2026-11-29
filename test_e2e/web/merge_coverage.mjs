// Merges the SPA's vitest and browser e2e coverage into one report, in
// tmp/frontend-coverage/. Run after both suites ran with coverage on
// (docs/contributor/testing.md — "Coverage").
import { readFileSync } from "node:fs";

import { CoverageReport } from "monocart-coverage-reports";

const INPUTS = ["tmp/vitest-coverage/coverage-final.json", "tmp/e2e-coverage/coverage-final.json"];

const report = new CoverageReport({
  name: "Frontend coverage (vitest + e2e)",
  outputDir: "tmp/frontend-coverage",
  reports: ["html", "console-summary", "markdown-summary"],
});
for (const file of INPUTS) {
  await report.add(JSON.parse(readFileSync(file, "utf8")));
}
await report.generate();
