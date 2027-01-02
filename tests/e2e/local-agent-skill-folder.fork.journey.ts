import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";

// Ours. An agent that runs on the server's own machine reads its skills from a folder in its home. Paperclip keeps that
// folder right: a damaged file is whole again at the next run, a link from before an upgrade follows the skill, and what
// a person put there stays.
test.setTimeout(180_000);

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

/** A company with the skill house-rules and a local Cursor agent that has it, plus a skill the person keeps there. */
async function setup(request: APIRequestContext, home: string) {
  const company = await json(await request.post("/api/companies", { data: { name: `Skill folder ${Date.now()}` } }));
  const settings = await json(await request.get("/api/instance/settings/experimental"));
  if (!settings.enableAgentChat) await json(await request.patch("/api/instance/settings/experimental", { data: { enableAgentChat: true } }));
  const skill = await json(await request.post(`/api/companies/${company.id}/skills`, { data: {
    name: "House rules", slug: "house-rules", description: "House rules",
    // Skills with the same text share one folder, so each test's skill has a text of its own.
    markdown: `---\nname: house-rules\ndescription: House rules\n---\n\nRead references/deep/limits.md (${randomUUID()})\n`,
  } }));
  await json(await request.patch(`/api/companies/${company.id}/skills/${skill.id}/files`, { data: { path: "references/deep/limits.md", content: "100\n" } }));
  const notes = path.join(home, "notes"), skills = path.join(home, ".cursor/skills");
  for (const folder of [notes, skills]) fs.mkdirSync(folder, { recursive: true });
  fs.writeFileSync(path.join(notes, "SKILL.md"), "buy milk\n");
  fs.symlinkSync(notes, path.join(skills, "my-notes"));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Local agent", adapterType: "cursor",
    adapterConfig: { command: path.resolve("tests/e2e/fixtures/local-skills-bin/agent"), model: "auto", cwd: home, env: { HOME: home } },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  await json(await request.post(`/api/agents/${agent.id}/skills/sync`, { data: { mode: "replace", desiredSkills: [skill.key] } }));
  const link = path.join(skills, fs.readdirSync(skills).find(name => name.startsWith("house-rules"))!);
  await expect.poll(async () => (await json(await request.get(`/api/agents/${agent.id}`))).lifecycleState, { timeout: 60_000 }).toMatch(/^(ready|active)$/);
  const chat = await json(await request.post(`/api/companies/${company.id}/chats/${agent.id}`, { data: {} }));
  return {
    company, agent, skill, link, pages: `/${company.issuePrefix}`,
    /** Put the link back the way a server from before the upgrade left it: to a folder of this skill's own old version. */
    linkFromBeforeTheUpgrade() {
      const old = path.join(path.dirname(process.env.PAPERCLIP_E2E_SERVER_CONFIG!), "skills", company.id, "__versions__", skill.id, randomUUID());
      fs.mkdirSync(path.join(old, "references/deep"), { recursive: true });
      fs.writeFileSync(path.join(old, "SKILL.md"), "Read references/deep/limits.md\n");
      fs.writeFileSync(path.join(old, "references/deep/limits.md"), "50\n");
      fs.unlinkSync(link);
      fs.symlinkSync(old, link);
    },
    /** The person asks in the chat, and reads the answer there. */
    async ask(page: Page, question: string, answer: string) {
      await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
      await expect(page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]')).toBeVisible({ timeout: 45_000 });
      await page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]').fill(question);
      const answers = async () => (await json(await request.get(`/api/issues/${chat.id}/comments?order=asc`)) as { body: string; authorAgentId: string | null }[])
        .filter(comment => comment.authorAgentId).map(comment => comment.body);
      const before = (await answers()).length;
      await page.getByTestId("task-chat-composer-send").last().click();
      await expect.poll(async () => (await answers()).length, { message: `an answer to "${question}"`, timeout: 60_000 }).toBeGreaterThan(before);
      expect((await answers()).at(-1), `the answer to "${question}"`).toBe(answer);
      await expect(page.locator('[data-conversation-message="agent"]').last()).toContainText(answer);
    },
  };
}

test("a damaged file in an agent's skill is whole again at its next run", async ({ page, request }, info) => {
  const f = await setup(request, info.outputPath("home"));
  await f.ask(page, "What is the limit?", "The limit is 100. Your notes say: buy milk.");
  const file = path.join(f.link, "references/deep/limits.md");
  fs.chmodSync(file, 0o644);
  fs.writeFileSync(file, "");
  await f.ask(page, "And now?", "The limit is 100. Your notes say: buy milk.");
});

test("a file in an agent's skill that became a link is whole again at its next run", async ({ page, request }, info) => {
  const f = await setup(request, info.outputPath("home"));
  await f.ask(page, "What is the limit?", "The limit is 100. Your notes say: buy milk.");
  const folder = path.join(f.link, "references/deep"), file = path.join(folder, "limits.md"), other = info.outputPath("other.md");
  fs.writeFileSync(other, "999\n");
  fs.chmodSync(folder, 0o755);
  fs.unlinkSync(file);
  fs.symlinkSync(other, file);
  // The person names the skill, so a run without it would fail.
  await f.ask(page, `What does [house-rules](skill://${f.skill.id}) say now?`, "The limit is 100. Your notes say: buy milk.");
  expect(fs.lstatSync(file).isFile(), "a file again, no link").toBe(true);
  expect(fs.readFileSync(other, "utf8"), "the file it pointed to is untouched").toBe("999\n");
});

test("after an upgrade an agent reads the skill's present version", async ({ page, request }, info) => {
  const f = await setup(request, info.outputPath("home"));
  f.linkFromBeforeTheUpgrade();
  await f.ask(page, "What is the limit?", "The limit is 100. Your notes say: buy milk.");
});

test("after an upgrade a skill that the person takes away is gone, and the person's own stays", async ({ page, request }, info) => {
  const f = await setup(request, info.outputPath("home"));
  f.linkFromBeforeTheUpgrade();
  await page.goto(`${f.pages}/agents/${f.agent.id}/skills`);
  const saved = page.waitForResponse(response => response.request().method() === "POST" && response.url().includes("/skills/sync"));
  await page.getByLabel("Disable house-rules").click({ timeout: 45_000 });
  expect((await saved).ok()).toBe(true);
  await expect(page.getByLabel("Enable house-rules")).toBeVisible();
  await page.screenshot({ path: info.outputPath("skill-taken-away.png") });
  await f.ask(page, "What is the limit?", "I have no house rules. Your notes say: buy milk.");
});
