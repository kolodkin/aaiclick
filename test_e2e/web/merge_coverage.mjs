// Merges the SPA's vitest and browser e2e coverage into one report, in
// tmp/frontend-coverage/. Run after both suites ran with coverage on
// (docs/contributor/testing.md — "Coverage").
//
// The two tools place statements differently, so merging their istanbul data
// by location counts most statements twice. Instead the merge keeps vitest's
// statements and marks one covered when the e2e run fully executed its first
// line. A partly run line ("covered/total") may hold the statement that did not
// run, so it does not count: the total is a lower bound.
import { readFileSync } from "node:fs";
import path from "node:path";

import { CoverageReport } from "monocart-coverage-reports";

const readJson = (file) => JSON.parse(readFileSync(file, "utf8"));
const vitest = readJson("tmp/vitest-coverage/coverage-final.json");
// { "src/x.ts": { "<line>": hits, or "covered/total" for a partly run line } }
const e2eLines = readJson("tmp/e2e-coverage/codecov.json").coverage;

const merged = {};
for (const cov of Object.values(vitest)) {
  const rel = path.relative(process.cwd(), cov.path);
  const hits = e2eLines[rel] ?? {};
  const ran = (line) => typeof hits[line] === "number" && hits[line] > 0;
  const s = {};
  for (const [id, n] of Object.entries(cov.s)) s[id] = n || (ran(cov.statementMap[id].start.line) ? 1 : 0);
  merged[rel] = { ...cov, path: rel, s };
}

// Branches and functions stay vitest's alone, so the summaries leave them out.
const metrics = ["statements", "lines"];
const report = new CoverageReport({
  name: "Frontend coverage (vitest + e2e)",
  outputDir: "tmp/frontend-coverage",
  reports: ["html", ["console-summary", { metrics }], ["markdown-summary", { metrics }]],
});
await report.add(merged);
await report.generate();
