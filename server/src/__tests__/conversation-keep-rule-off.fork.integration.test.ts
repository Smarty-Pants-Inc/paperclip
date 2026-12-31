// Fork integration test (real Postgres and the real heartbeat). PAPERCLIP_KEEP_CONVERSATION_ON_SETTINGS_CHANGE=off gives back the rule from
// before conversation-keep-rule.fork.ts: a changed setting begins a new conversation, except where an exact-match replay keeps it.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, describe, expect, it, vi } from "vitest";
import { projects } from "@paperclipai/db";
import { instanceSettingsService } from "../services/instance-settings.js";
import { settingsChangeFixture, support, toldAbout, type Seeded } from "./helpers/settings-change-conversation.fork.js";

// Read once, when the module loads: as at a server's start.
const saved = vi.hoisted(() => {
  const name = "PAPERCLIP_KEEP_CONVERSATION_ON_SETTINGS_CHANGE", before = process.env[name];
  process.env[name] = "off";
  return { name, before };
});

describe.skipIf(!support.supported)("the rule for settings changes switched off (fork)", () => {
  const { seed, expectStarted, expectSameConversation, expectNewConversation } = settingsChangeFixture();
  afterAll(() => { if (saved.before === undefined) delete process.env[saved.name]; else process.env[saved.name] = saved.before; });
  const NOTE = "Look up meeting notes before you answer.";
  const cases: [string, boolean, (t: Seeded) => Promise<string | void>][] = [
    ["a secret's new version", false, t => t.rotate()],
    ["an unchanged save", false, async t => { await t.saveSettings(); }],
    ["a skill added", false, async t => {
      const skill = await t.skills.createLocalSkill(t.companyId, { name: `Billing ${randomUUID().slice(0, 6)}`, markdown: "# Billing\nOne.\n" });
      await t.saveSettings({ paperclipSkillSync: { desiredSkills: [t.skill!.key, skill.key] } }); }],
    ["a newly connected app's note, on a row with its app list", true, async t => { await t.connectApp("Meeting notes", NOTE); }],
    ["an agent setting", false, async t => { await t.saveSettings({ idleTimeoutMs: 60_000, lifecycleMode: "warm" }); }],
    ["a first workspace policy of the project", true, async t => {
      await t.db.update(projects).set({ executionWorkspacePolicy: { enabled: true, defaultMode: "shared_workspace" } }).where(eq(projects.id, t.projectId)); }],
    ["the agent's instructions", true, t => t.editInstructions()],
    ["a skill's new version", true, async t => { await t.skills.updateFile(t.companyId, t.skill!.id, "SKILL.md", `# Release\nVersion ${randomUUID()}.\n`); }],
    ["nothing", true, async () => {}],
  ];
  it.each(cases)("%s: kept %s, as before", async (_name, kept, change) => {
    const t = await seed({ skill: true, instructions: true });
    await instanceSettingsService(t.db).updateExperimental({ enableIsolatedWorkspaces: true });
    const first = await t.run();
    expectStarted(first, t.first);
    const value = await change(t) ?? t.first;
    const second = await t.run();
    if (kept) expectSameConversation(first, second, value); else expectNewConversation(first, second, value);
    expect(toldAbout(second)).toBeNull();
  }, 120_000);
});
