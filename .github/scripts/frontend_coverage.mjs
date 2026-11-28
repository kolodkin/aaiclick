// Frontend coverage for coverage-nightly: the e2e suite's istanbul dumps
// (tmp/frontend-e2e-coverage/*.json) and vitest's coverage-final.json.
// The two instrument differently, so their statement maps cannot be merged;
// the combined number is per line: a line counts as covered if either suite ran it.
// Usage: node frontend_coverage.mjs <vitest coverage-final.json> <e2e dump dir> <e2e html dir>
import fs from "node:fs";
import path from "node:path";
import libCoverage from "istanbul-lib-coverage";
import libReport from "istanbul-lib-report";
import libSourceMaps from "istanbul-lib-source-maps";
import reports from "istanbul-reports";

const [vitestJson, e2eDir, e2eHtml] = process.argv.slice(2);
const read = (file) => (fs.existsSync(file) ? JSON.parse(fs.readFileSync(file, "utf8")) : {});

const vitest = libCoverage.createCoverageMap(read(vitestJson));
const dumps = fs.existsSync(e2eDir) ? fs.readdirSync(e2eDir).filter((f) => f.endsWith(".json")) : [];
const raw = libCoverage.createCoverageMap({});
for (const f of dumps) raw.merge(read(path.join(e2eDir, f)));
// The bundle's counters are in transformed-JS lines; map them back to the .ts/.tsx source.
const e2e = await libSourceMaps.createSourceMapStore().transformCoverage(raw);

if (dumps.length) {
  const context = libReport.createContext({ dir: e2eHtml, coverageMap: e2e });
  reports.create("html").execute(context);
}

// file -> line -> hit, over both suites
const lines = new Map();
for (const map of [vitest, e2e]) {
  for (const file of map.files()) {
    const byLine = lines.get(file) ?? new Map();
    for (const [line, hits] of Object.entries(map.fileCoverageFor(file).getLineCoverage())) {
      byLine.set(line, (byLine.get(line) ?? false) || hits > 0);
    }
    lines.set(file, byLine);
  }
}

const pct = (covered, total) => (total ? ((100 * covered) / total).toFixed(1) : "0.0");
const summary = (map) => map.getCoverageSummary().lines;
const v = summary(vitest);
const e = summary(e2e);
const byDir = new Map();
for (const [file, byLine] of lines) {
  const dir = path.relative(process.cwd(), path.dirname(file));
  const [total, covered] = byDir.get(dir) ?? [0, 0];
  const hit = [...byLine.values()].filter(Boolean).length;
  byDir.set(dir, [total + byLine.size, covered + hit]);
}
const total = [...byDir.values()].reduce((a, [t]) => a + t, 0);
const covered = [...byDir.values()].reduce((a, [, c]) => a + c, 0);

const out = [
  `## Frontend coverage (lines): ${pct(covered, total)}% combined`,
  "",
  `- vitest: ${pct(v.covered, v.total)}% (${v.covered}/${v.total})`,
  `- e2e (\`test_e2e/web/\`, ${dumps.length} dumps): ${pct(e.covered, e.total)}% (${e.covered}/${e.total})`,
  "",
  "| Directory | Lines | Combined |",
  "|---|--:|--:|",
  ...[...byDir].sort(([a], [b]) => a.localeCompare(b)).map(([dir, [t, c]]) => `| \`${dir}\` | ${t} | ${pct(c, t)}% |`),
];
console.log(out.join("\n"));
