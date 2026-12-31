import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

// Ours. An agent that waits for somebody else's work books its next check. That holds nothing up, so the reminder above the
// message field stays away while a person is talking with the agent. Later it says that they can write any time, what the
// agent will check, and when it last checked back, so that "Check now" never brings back the same words.
test.setTimeout(180_000);

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}

for (const [form, viewport] of [["desktop", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) {
  test(`a booked check stays out of a conversation, and later says what it waits for (${form})`, async ({ page, request }, testInfo) => {
    const f = await setup(request);
    const sql = database();
    try {
      await page.setViewportSize(viewport);
      await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
      await json(await request.patch(`/api/agents/${f.agent.id}`, { data: { adapterConfig: {
        command: process.execPath, args: [path.resolve("tests/e2e/fixtures/books-a-check.mjs")], graceSec: 1 } } }));
      const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
        title: "Bring me the designer's page", status: "todo", assigneeAgentId: f.agent.id } }));
      const answered = (turns: number) => expect.poll(async () => {
        const [comments, live, issue] = await Promise.all(["/comments", "/live-runs", ""].map(async part =>
          json(await request.get(`/api/issues/${task.id}${part}`))));
        return live.length === 0 && issue.executionState?.monitor?.status === "scheduled"
          && comments.filter((comment: any) => comment.authorAgentId).length;
      }, { timeout: 60_000, message: `turn ${turns} has answered and booked its check` }).toBe(turns);
      const strip = page.getByTestId("issue-monitor-composer-strip");
      const banner = page.locator('[role="note"]:not([data-testid])', { hasText: "You can write any time" });
      // Both places show the note of the check as it was written, in two lines at most.
      const bothSay = async (note: string) => {
        for (const place of [strip, banner]) {
          const line = place.getByText(`It will check: ${note}`, { exact: true });
          await expect(line).toBeVisible({ timeout: 30_000 });
          expect(await line.evaluate(el => Math.round(el.clientHeight / parseFloat(getComputedStyle(el).lineHeight))),
            "the note takes two lines at most").toBeLessThanOrEqual(2);
        }
      };
      const picture = (name: string) => page.screenshot({ path: testInfo.outputPath(`${name}.png`) });

      await answered(1);
      await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
      await expect(strip, "nobody has written yet, so the check is named").toContainText("You can write any time", { timeout: 30_000 });
      await bothSay("Check plan A. Then tell Sam.");
      for (const place of [strip, banner]) await expect(place, "it hasn't checked yet").not.toContainText("Last checked");
      await picture("1-before-anybody-writes");

      await send(page, "How is it going?");
      await expect(strip, "the message puts the reminder away").toHaveCount(0);
      await answered(2);
      await expect(page.getByText("The page isn't there yet.")).toHaveCount(2, { timeout: 30_000 });
      await expect(strip, "it stays away after the answer").toHaveCount(0);
      await expect(banner).toHaveCount(0);
      await picture("2-while-talking");

      await sql`update issue_comments set created_at = created_at - interval '61 minutes' where issue_id = ${task.id}`;
      await page.reload();
      await expect(strip, "an hour after the last message it's back").toContainText("You can write any time", { timeout: 30_000 });
      const checkNow = async (turn: number) => {
        await strip.getByRole("button", { name: "Check now" }).click();
        await answered(turn);
        const { lastTriggeredAt } = (await json(await request.get(`/api/issues/${task.id}`))).executionState.monitor;
        const at = await page.evaluate(time => new Intl.DateTimeFormat(undefined, { hour: "numeric", minute: "2-digit" }).format(new Date(time)), lastTriggeredAt);
        for (const place of [strip, banner]) {
          await expect(place, "after Check now it says when the agent last checked back").toContainText(/Last checked back: [^·]*, /, { timeout: 30_000 });
          await expect(place).toContainText(`, ${at}`);
        }
      };
      await checkNow(3);
      await bothSay("Check plan A. Then tell Sam.");
      await picture("3-after-check-now");
      // Now the agent books a check of something it has never looked at. The time is about the agent, so it stays true.
      await checkNow(4);
      await bothSay("Check plan B. Then tell Sam.");
      for (const place of [strip, banner]) await expect(place, "plan B itself hasn't been checked").not.toContainText("Last checked:");
      await picture("4-another-check");
      expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth), "nothing runs off the side").toBe(true);

      // Other bookings on a task that hasn't been checked yet: a long note, no note at all, and the server's own wait for a
      // provider's quota, whose note is an instruction to the server.
      const other = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
        title: "Look again tomorrow", status: "backlog", assigneeAgentId: f.agent.id } }));
      await sql`update issues set status = 'in_progress' where id = ${other.id}`;
      const book = async (monitor: { notes?: string; serviceName?: string }) => {
        await json(await request.patch(`/api/issues/${other.id}`, { data: { executionPolicy: { monitor: {
          nextCheckAt: new Date(Date.now() + 86_400_000).toISOString(), scheduledBy: "board", ...monitor } } } }));
        await page.goto(`/${f.company.issuePrefix}/issues/${other.identifier}`);
      };
      const long = "Is Dr. Lee's page ready? ".repeat(20).trim();
      await book({ notes: long });
      await bothSay(long);
      await picture("5-a-long-note");
      for (const monitor of [{}, { serviceName: "AI provider quota", notes: "Provider usage quota reached; retry the original assignee at the provider reset time." }]) {
        await book(monitor);
        for (const place of [strip, banner]) {
          await expect(place).toContainText("You can write any time", { timeout: 30_000 });
          await expect(place).not.toContainText(/It will check|Last checked/);
        }
      }
    } finally {
      await sql.end();
      await f.restore();
    }
  });
}
