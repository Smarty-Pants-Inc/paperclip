// @vitest-environment jsdom
import { renderToStaticMarkup } from "react-dom/server";
import { expect, it, vi } from "vitest";
import { SuccessRateChart } from "./ActivityCharts";

it("scores only finished runs and uses grey for small samples only today", ({ onTestFinished }) => {
  vi.useFakeTimers({ toFake: ["Date"] });
  onTestFinished(() => { vi.useRealTimers(); });
  vi.setSystemTime(new Date("2026-04-16T00:15:00Z"));
  const day = (date: string, succeeded: number, recovered: number, failed: number, other: number) => ({
    date, succeeded, recovered, failed, other, total: succeeded + recovered + failed + other, failedByErrorCode: {},
  });
  const chart = document.createElement("div");
  chart.innerHTML = renderToStaticMarkup(<SuccessRateChart activity={[
    day("2026-04-10", 321, 17, 6, 351),
    day("2026-04-11", 0, 0, 0, 12),
    day("2026-04-12", 0, 0, 0, 0),
    day("2026-04-13", 1, 0, 5, 0),
    day("2026-04-14", 4, 0, 6, 0),
    day("2026-04-15", 343, 0, 1, 0),
    day("2026-04-16", 1, 0, 8, 0),
  ]} />);
  const columns = chart.querySelectorAll<HTMLElement>("[title]");
  const bar = (index: number) => columns[index]!.firstElementChild as HTMLElement;
  expect.soft(columns[0]!.title).toBe("2026-04-10: 98% of 344 finished runs ended well, 17 of them only on a later try. Not counted: 351 that were stopped or cut off, are waiting or still at work.");
  expect.soft(parseFloat(bar(0).style.height)).toBeCloseTo(100 * 338 / 344);
  expect.soft(bar(0).style.backgroundColor).toBe("var(--status-task-icon-done)");
  expect.soft(columns[1]!.title).toBe("2026-04-11: no run has finished yet. 12 were stopped or cut off, are waiting or still at work.");
  expect.soft(columns[2]!.title).toBe("2026-04-12: no runs.");
  expect.soft(bar(1).classList.contains("bg-muted/30")).toBe(true);
  expect.soft(bar(1).style.backgroundColor).toBe("");
  expect.soft(bar(3).style.backgroundColor).toBe("var(--status-task-icon-blocked)");
  expect.soft(bar(4).style.backgroundColor).toBe("var(--status-task-icon-blocked)");
  expect.soft(columns[5]!.title).toBe("2026-04-15: 99% of 344 finished runs ended well.");
  expect.soft(bar(6).style.backgroundColor).toBe("var(--hex-737373)");
  chart.innerHTML = renderToStaticMarkup(<SuccessRateChart activity={[day("2026-04-16", 4, 0, 6, 0)]} />);
  expect(chart.querySelector<HTMLElement>("[title] > div")!.style.backgroundColor).toBe("var(--status-task-icon-blocked)");
  // Both pages always hand over fourteen days, also when nothing has ever run.
  chart.innerHTML = renderToStaticMarkup(<SuccessRateChart activity={Array.from({ length: 14 }, (_, index) =>
    day(`2026-04-${String(index + 3).padStart(2, "0")}`, 0, 0, 0, 0))} />);
  expect(chart.textContent).toBe("No runs yet");
});
