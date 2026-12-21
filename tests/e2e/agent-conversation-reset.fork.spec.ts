import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { edit, json, save, setup } from "./agent-configuration.shared";

test("changing the adapter asks once with the saved count and only repeats the PATCH on consent", async ({ page, request }) => {
  const { agent, company, url } = await setup(request);
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  try {
    await sql`insert into agent_task_sessions (company_id, agent_id, adapter_type, task_key)
      select ${company.id}, ${agent.id}, ${agent.adapterType}, 'task-' || n from generate_series(1, 2) n`;
    const sessions = () => sql`select id from agent_task_sessions where company_id = ${company.id} and agent_id = ${agent.id} order by id`;
    const before = await sessions();
    const patches: Record<string, unknown>[] = [];
    page.on("request", req => {
      if (req.method() === "PATCH" && new URL(req.url()).pathname === `/api/agents/${agent.id}`) patches.push(req.postDataJSON());
    });
    await page.goto(`${url}/advanced`);
    await edit(page, doc => {
      doc.spec.adapterType = "codex_local";
      doc.spec.adapterConfig = { model: "gpt-5.6-sol" };
    });
    const prompts: string[] = [];
    page.on("dialog", async dialog => {
      prompts.push(dialog.message());
      if (prompts.length === 2) {
        await sql`insert into agent_task_sessions (company_id, agent_id, adapter_type, task_key)
          values (${company.id}, ${agent.id}, ${agent.adapterType}, 'task-3')`;
      }
      if (prompts.length === 2 || prompts.length === 4) await dialog.accept();
      else await dialog.dismiss();
    });
    const button = page.getByRole("button", { name: "Save changes", exact: true });
    await button.click();
    await expect(page.getByRole("alert")).toBeVisible();
    expect(prompts).toEqual([expect.stringContaining("2 saved conversations")]);
    expect(patches).toHaveLength(1);
    expect(patches[0]).not.toHaveProperty("confirmResetConversations");
    expect((await json(await request.get(`/api/agents/${agent.id}`))).adapterType).toBe(agent.adapterType);
    expect(await sessions()).toEqual(before);
    await expect(button).toBeEnabled();
    await button.click();
    await expect.poll(() => prompts.length).toBe(3);
    await expect(button).toBeEnabled();
    expect(prompts[2]).toContain("3 saved conversations");
    expect(await sessions()).toHaveLength(3);
    expect(patches).toEqual([patches[0], patches[0], { ...patches[0], confirmResetConversations: true,
      savedSessionFingerprint: expect.stringMatching(/^[a-f0-9]{64}$/) }]);
    await save(page);
    expect(prompts).toEqual([prompts[0], prompts[0], expect.stringContaining("changed"), expect.stringContaining("3 saved conversations")]);
    expect(patches.slice(3)).toEqual([patches[0], { ...patches[0], confirmResetConversations: true,
      savedSessionFingerprint: expect.stringMatching(/^[a-f0-9]{64}$/) }]);
    expect(patches[4].savedSessionFingerprint).not.toBe(patches[2].savedSessionFingerprint);
    expect((await json(await request.get(`/api/agents/${agent.id}`))).adapterType).toBe("codex_local");
    expect(await sessions()).toHaveLength(0);
  } finally {
    await sql.end();
  }
});
