import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// No run is told how to write. The product used to offer "Simplified English Interactions", which added a writing
// style to every run's prompt, and a skill for the same. Neither is offered now, and a saved "on" is ignored.
function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

test("the writing-style setting and skill are offered nowhere, and a saved 'on' reaches no run", async ({ page, request }, testInfo) => {
  const f = await setup(request);
  try {
    await json(await request.patch("/api/instance/settings/experimental", { data: { enableSimplifiedEnglishInteractions: true } }));

    await page.goto(`/${f.company.issuePrefix}/company/settings/instance/experimental`);
    await expect(page.getByText("Record Databases", { exact: true }).first(), "the experimental settings are drawn").toBeVisible({ timeout: 45_000 });
    await expect.soft(page.getByText(/simplified\s+(technical\s+)?english/i), "no such setting on the page").toHaveCount(0);
    await page.screenshot({ path: testInfo.outputPath("experimental-settings.png"), fullPage: true });

    const catalog = await json(await request.get("/api/skills/catalog"));
    expect(JSON.stringify(catalog), "the catalog still lists its other skills").toContain("release-announcement");
    expect.soft(JSON.stringify(catalog), "no such skill in the catalog").not.toMatch(/simplified-english/i);
    const byName = await request.get(`/api/skills/catalog/${encodeURIComponent("paperclipai/optional/content/simplified-english")}`);
    expect.soft(byName.status(), "nor by its name").toBe(404);

    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, {
      data: { title: "Say hello", status: "todo", assigneeAgentId: f.agent.id },
    }));
    const sql = database();
    try {
      const snapshots = async () => (await sql`select context_snapshot::text as text from heartbeat_runs
        where agent_id = ${f.agent.id} and context_snapshot::text like ${`%${task.id}%`}`)
        .map((row: { text: string }) => row.text).filter((text: string) => text.includes("simplifiedEnglishInteractions"));
      await expect.poll(async () => (await snapshots()).length, { message: "a run was prepared for the task", timeout: 45_000 }).toBeGreaterThan(0);
      expect.soft((await snapshots()).filter((text: string) => /"simplifiedEnglishInteractions":\s*true/.test(text)), "no run is told how to write").toEqual([]);
    } finally {
      await sql.end();
    }
  } finally {
    await request.patch("/api/instance/settings/experimental", { data: { enableSimplifiedEnglishInteractions: false } });
    await f.restore();
  }
});
