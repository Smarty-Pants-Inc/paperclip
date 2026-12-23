import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// A task opens on its newest entries and the person's last message. Automatic restarts save a notice each,
// so a few of them used to push the agent's answer to that message behind "More messages".
const QUESTION = "Can we say that it flies in very light wind?";
const ANSWER = "Done. It now says that it flies when the flags hang still.";

for (const [form, viewport] of [["desktop", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) {
  test(`the agent's last answer is on a task when it opens, whatever notices follow it (${form})`, async ({ page, request }, testInfo) => {
    const f = await setup(request);
    const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
    const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
    try {
      await page.setViewportSize(viewport);
      const [agent] = await json(await request.get(`/api/companies/${f.company.id}/agents`));
      const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, {
        data: { title: "Write the catalogue texts", description: "Two sentences each.", status: "backlog" },
      }));
      const save = (minutesAgo: number, author: "user" | "agent" | "system", body: string) => sql`
        insert into issue_comments (company_id, issue_id, author_type, author_user_id, author_agent_id, body, presentation, created_at)
        values (${f.company.id}, ${task.id}, ${author}, ${author === "user" ? "local-board" : null}, ${author === "agent" ? agent.id : null}, ${body},
          ${author === "system" ? sql.json({ kind: "system_notice", tone: "danger", title: "Task could not continue", detailsDefaultOpen: false }) : null},
          now() - ${`${minutesAgo} minutes`}::interval)`;
      await save(90, "user", QUESTION);
      await save(80, "agent", ANSWER);
      for (const minutesAgo of [50, 40, 30, 20, 10]) await save(minutesAgo, "system", "The task could not continue.");
      await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
      const history = page.getByTestId("task-chat-history-content");
      await expect(history.getByText(QUESTION)).toBeVisible({ timeout: 30_000 });
      await page.screenshot({ path: testInfo.outputPath(`task-last-answer-${form}.png`) });
      await expect(history.getByText(ANSWER), "the answer to the last question").toBeVisible();
    } finally {
      await sql.end();
      await f.restore();
    }
  });
}
