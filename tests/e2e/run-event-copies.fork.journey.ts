import { existsSync } from "node:fs";
import { expect, test } from "@playwright/test";
import { startRunEventCopyFixture, type EventRow } from "../../server/src/__tests__/helpers/run-event-copies.fork.js";

test("the run's events survive shortening and remain readable during an outage", async ({ browser }) => {
  test.setTimeout(360_000);
  const f = await startRunEventCopyFixture();
  try {
    const owner = await f.company();
    const prefix = "C" + owner.companyId.slice(0, 7).toUpperCase();
    const server = await f.startServer({ SERVE_UI: "true",
      PAPERCLIP_UI_DEV_MIDDLEWARE: String(!existsSync(new URL("../../ui/dist/index.html", import.meta.url))) });
    const url = (id: string) => `${server.origin}/${prefix}/agents/${owner.agentId}/runs/${id}`;
    const empty = await f.finishedRun(owner, []);
    for (const [provider, width] of [["codex", 1366], ["claude", 390]] as const) {
      const page = await browser.newPage({ viewport: { width, height: 850 }, isMobile: width < 500 });
      const event = (seq: number, eventType: string, payload: object): EventRow => ({
        seq, eventType, payload: { prpEvent: { eventType, schema: "paperclip.prp.event.v1", payload } },
      });
      const rows = [
        event(1, "turn.submitted", { text: "Check the weather" }),
        event(2, "item.delta", { kind: "reasoning", text: "searching for the forecast" }),
        event(3, "item.completed", { kind: "reasoning", text: "Found the city" }),
        event(4, "item.completed", { kind: provider === "claude" ? "tool_result" : "commandExecution",
          item: { result: "Rain ".repeat(90) + "tomorrow" } }),
        event(5, "item.completed", { kind: "agentMessage", text: "Take an umbrella." }),
      ];
      const run = await f.finishedRun(owner, rows, { driverKind: provider === "claude" ? "claude_code" : "codex_app_server" });
      await page.goto(url(empty));
      await expect(page.getByText("No log events.", { exact: true })).toBeVisible({ timeout: 60_000 });
      await page.goto(url(run));
      const full = page.getByText("Events (5)", { exact: true }).locator("..");
      await expect(full).toBeVisible({ timeout: 60_000 });
      const before = await full.innerText();
      expect(before).toContain("searching for the forecast");
      expect((await f.copy(owner.companyId, run)).summary).toMatchObject({ copied: 1 });
      await f.omitSecond(run);
      await page.reload();
      await expect(full).toBeVisible({ timeout: 30_000 });
      expect(await full.innerText()).toBe(before);
      const fail = f.objects.refuse({ method: "GET", matches: key => key.includes(run) });
      await page.reload();
      await expect(page.getByText(/Full event history is unavailable/)).toBeVisible({ timeout: 30_000 });
      await expect(page.getByText("Events (4)", { exact: true }).locator("..")).toContainText("Take an umbrella.");
      fail.lift();
      await page.reload();
      await expect(full).toBeVisible({ timeout: 30_000 });
      expect(await full.innerText()).toBe(before);
      await page.close();
    }
  } finally { await f.close(); }
});
