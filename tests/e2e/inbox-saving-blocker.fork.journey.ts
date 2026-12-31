import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json } from "./agent-chat.shared";

for (const width of [1280, 393]) test(`the Inbox names the tasks still in the way through save and reopen (${width}px)`, async ({ page, request }, info) => {
  await page.setViewportSize({ width, height: 852 });
  const company = await json(await request.post("/api/companies", { data: { name: "Stationery" } }));
  const task = async (title: string) => json(await request.post(`/api/companies/${company.id}/issues`, { data: { title, status: "todo" } }));
  const held = await task("Print the invitations");
  const artwork = await task("Draw the map");
  const paper = await task("Pick the paper");
  const action = "Choose the print shop.";
  await json(await request.patch(`/api/issues/${held.id}`, { data: {
    status: "blocked", unblockDescriptor: { owner: "board", action }, blockedByIssueIds: [artwork.id, paper.id],
  } }));

  // Pin each save state in the journey's disposable database; no race with a real-time save.
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  try {
    const [workspace] = await sql`insert into execution_workspaces (company_id, name, mode, strategy_type)
      values (${company.id}, 'Design', 'isolated_workspace', 'git_worktree') returning id`;
    const [save] = await sql`insert into workspace_operations (company_id, issue_id, execution_workspace_id, phase, status)
      values (${company.id}, ${artwork.id}, ${workspace.id}, 'workspace_finalize', 'running') returning id`;
    await sql`update issues set status = 'done', execution_workspace_id = ${workspace.id} where id = ${artwork.id}`;
    await sql`update issues set status = 'done' where id = ${paper.id}`;

    // The reopened task's own stalled-chain card can also mention the held task in its footer.
    const card = page.locator("[data-attention-card]").filter({ has: page.getByRole("heading", { name: held.title }) });
    const check = async (step: string, names: string[]) => {
      await page.goto(`/${company.issuePrefix}/decisions`);
      await expect(card).toBeVisible({ timeout: 30_000 });
      for (const name of names.length ? names : [action]) await expect(card).toContainText(name);
      for (const name of [artwork.title, paper.title]) if (!names.includes(name)) await expect(card).not.toContainText(name);
      await card.screenshot({ path: info.outputPath(`${step}.png`) });
    };
    await check("saving", [artwork.title]);
    await sql`update workspace_operations set status = 'succeeded', finished_at = now() where id = ${save.id}`;
    await check("saved", []);
    await sql`update issues set status = 'todo' where id = ${artwork.id}`;
    await check("reopened", [artwork.title]);
    await sql`update issues set status = 'cancelled' where id = ${paper.id}`;
    await check("both", [artwork.title, paper.title]);
  } finally {
    await sql.end();
    await request.delete(`/api/companies/${company.id}`);
  }
});
