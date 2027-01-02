// test-budget:allow-standalone-db: the real Runner needs its own sandbox port, queue and storage.
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, expect, vi } from "vitest";
import { agents, environments } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { companySkillService } from "../company-skills.js";

// Exercise exact-match replay, not the newer, broader settings exception.
const keepRuleSwitch = vi.hoisted(() => {
  const name = "PAPERCLIP_KEEP_CONVERSATION_ON_SETTINGS_CHANGE", before = process.env[name];
  process.env[name] = "off";
  return { name, before };
});
afterAll(() => { if (keepRuleSwitch.before === undefined) delete process.env[keepRuleSwitch.name]; else process.env[keepRuleSwitch.name] = keepRuleSwitch.before; });

describeEmbeddedPostgres("Pi cold continuation after changing the agent", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt.each(["added skill", "model and idle time"])("appends a turn on a new Runner: %s", async change => {
    t = await refusingSandboxTask(fixture, { ownProcesses: true });
    const settings = (patch: Record<string, unknown>) => t.db.update(agents)
      .set({ adapterConfig: sql`${agents.adapterConfig} || ${JSON.stringify(patch)}::jsonb` }).where(eq(agents.id, t.agentId));
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const { thread } = (await t.opens())[0]!;
    expect(thread).toBeTruthy();
    expect(t.launches).toHaveLength(1);

    expect(first!.runnerProfileJson!.nativeExecutionInput).toMatchObject({
      session: { lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 } },
    });
    let skillKey: string | undefined;
    if (change === "added skill") {
      const skill = await companySkillService(t.db).createLocalSkill(t.companyId, { name: "Ledger", markdown: "# Ledger\nUse the ledger." });
      skillKey = skill.key;
      await settings({ paperclipSkillSync: { desiredSkills: [skill.key] } });
    } else {
      await settings({ model: "example/second" });
      await t.db.update(environments).set({ config: sql`${environments.config} || '{"runnerLifecycleMode":"warm","runnerIdleTimeoutMs":1800000}'::jsonb` })
        .where(eq(environments.id, t.environmentId));
    }

    await t.say("Check April too.");
    const runs = await t.drain();
    expect(runs).toHaveLength(2);
    const next = runs[1]!;
    expect(next.status, next.error ?? "second turn").toBe("succeeded");
    expect(next.nativeSessionId).toBe(first!.nativeSessionId);
    const execution = next.runnerProfileJson!.nativeExecutionInput;
    if (skillKey) {
      expect(execution).toMatchObject({ runtimeContext: { skills: expect.arrayContaining([expect.objectContaining({ key: skillKey })]) } });
    } else {
      expect(execution).toMatchObject({ provider: { model: "example/second" }, session: { lifecyclePolicy: { idleTimeoutMs: 1_800_000 } } });
    }
    expect(t.launches).toHaveLength(2);
    expect(await t.opens()).toEqual([{ event: "start", thread }, { event: "resume", thread }]);
    expect(await t.turns()).toMatchObject([{ thread, before: 0 }, { thread, before: 1 }]);
    const transcript = (await t.histories()).at(-1)!;
    const messages = transcript.trim().split("\n").map(line => JSON.parse(line).message).filter(m => m?.role === "user");
    expect(messages.map(m => m.content)).toEqual([expect.stringContaining("Check March."), expect.stringContaining("Check April too.")]);
  }, 180_000);
});
