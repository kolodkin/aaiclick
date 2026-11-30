import { expect, test } from "vitest";
import { render } from "vitest-browser-react";

import { ResultsTable } from "./ResultsTable";

const LONG_TEXT = "x".repeat(80);
const JSON_VALUE = JSON.stringify({ user: { name: "ada", tags: ["a", "b"] }, pad: "y".repeat(60) });

function renderTable(values: string[]) {
  return render(<ResultsTable columns={["v"]} rows={values.map((v) => [v])} shownIdx={[0]} testid="grid" />);
}

// req: designs/ui/cell-popup
test("only a value too wide for its column gets the popup button", async () => {
  const screen = renderTable(["short", LONG_TEXT, "two\nlines"]);
  await expect.element(screen.getByTestId("grid")).toBeInTheDocument();
  expect(screen.getByTestId("cell-expand").elements()).toHaveLength(2);
});

// req: designs/ui/cell-popup
test("JSON opens as a tree with a Raw toggle; Close dismisses it", async () => {
  const screen = renderTable([JSON_VALUE]);
  await screen.getByRole("button", { name: "Open v value" }).click();

  const modal = screen.getByRole("dialog", { name: "Cell value: v" });
  await expect.element(modal.getByTestId("cell-data-format")).toHaveTextContent("json");
  await expect.element(modal.getByText("ada")).toBeInTheDocument();

  await modal.getByTestId("cell-data-raw-toggle").click();
  await expect.element(modal.getByTestId("cell-data-raw")).toHaveTextContent(JSON_VALUE);

  await modal.getByTestId("cell-data-close").click();
  await expect.element(screen.getByTestId("cell-data-modal")).not.toBeInTheDocument();
});

// req: designs/ui/cell-popup
test("plain text opens wrapped and raw; the backdrop dismisses it", async () => {
  const screen = renderTable([LONG_TEXT]);
  await screen.getByTestId("cell-expand").click();

  const modal = screen.getByTestId("cell-data-modal");
  await expect.element(modal.getByTestId("cell-data-raw")).toHaveTextContent(LONG_TEXT);
  expect(modal.getByTestId("cell-data-format").elements()).toHaveLength(0);

  // A click inside the panel keeps it open; one on the backdrop itself closes it.
  // Tests load no Tailwind, so the backdrop has no area to click: dispatch on it.
  await modal.getByTestId("cell-data-raw").click();
  await expect.element(modal).toBeInTheDocument();
  modal.element().dispatchEvent(new MouseEvent("click", { bubbles: true }));
  await expect.element(modal).not.toBeInTheDocument();
});
