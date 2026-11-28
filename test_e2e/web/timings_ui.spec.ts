// The job Timings and Duration tabs over the seeded multi-state graph.
import { DEFAULT_TASKS, seedGraphJob } from "./api";
import { expect, openPage, spaBuilt, test } from "./fixtures";

test.skip(!spaBuilt, "SPA build missing; run `npm run build`");

let seededJobId: string;

test.beforeAll(() => {
  seededJobId = seedGraphJob("timings_ui_demo");
});

// req: user_guide/ui/job-timings
test("timings tab renders a row per task", async ({ page, shot }) => {
  await openPage(page, `/?p=@job ${seededJobId} timings`);
  await page.getByTestId("job-timings").waitFor({ timeout: 15_000 });
  await shot("timings-seeded");

  await expect(page.getByTestId("timings-row")).toHaveCount(DEFAULT_TASKS.length);
  expect(await page.locator(".tl-bar").count()).toBeGreaterThanOrEqual(1);
  const offAxis = await page.evaluate(
    () =>
      [...document.querySelectorAll(".tl-bar")].filter((bar) => {
        const b = bar.getBoundingClientRect();
        const t = bar.parentElement!.getBoundingClientRect();
        return b.left < t.left - 1 || b.right > t.right + 1;
      }).length,
  );
  expect(offAxis).toBe(0);
});

// req: user_guide/ui/job-timings
test("duration tab ranks longest first", async ({ page, shot }) => {
  await openPage(page, `/?p=@job ${seededJobId} duration`);
  await page.getByTestId("duration-row").first().waitFor({ timeout: 15_000 });
  await shot("duration-seeded");

  const times = await page.getByTestId("duration-row").locator(".tl-num").allInnerTexts();
  const seconds = times.map((t) => (t.endsWith("s") && !t.includes("m") ? parseFloat(t) : 1e9));
  expect(seconds).toEqual([...seconds].sort((a, b) => b - a));
});
