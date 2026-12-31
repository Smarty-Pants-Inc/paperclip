// What the start compares, the page has to compare before a Retry: settings, people and the saved run itself.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agents, environments, heartbeatRuns } from "@paperclipai/db";
import { boxIt, useBrokenOffTask } from "../../__tests__/helpers/broken-off-task.fork.js";
import { describeEmbeddedPostgres } from "../../__tests__/helpers/native-restart.js";

describeEmbeddedPostgres("something changed after two broken turns, before somebody reads the page and presses Retry", () => {
  const { brokenOff, warning, compare } = useBrokenOffTask();

  boxIt.each([
    ["provider", { model: "other/first" }, "the agent now uses another AI provider"],
    ["account", { env: { ANTHROPIC_API_KEY: "test-only" } }, "the agent's AI account changed"],
    ["same route", { model: "example/second" }, null],
  ] as const)("settings changed before reading: %s", async (setting, change, reason) => {
    const s = await brokenOff("task", "broken", "broken");
    if (setting === "same route") {
      const { agentId, companyId, issueId, db } = s.talk;
      // Read before and after a trust boundary, then restore it for the same-route control.
      const agent = and(eq(agents.companyId, companyId), eq(agents.id, agentId));
      await db.update(agents).set({ permissions: { trustPreset: "low_trust_review", authorizationPolicy: {
        trustPreset: "low_trust_review", trustBoundary: { mode: "low_trust_review", companyId, issueIds: [issueId] },
      } } }).where(agent);
      expect.soft((await s.page()).retryConversation).toEqual(warning("the agent's trust level changed"));
      await db.update(agents).set({ permissions: {} }).where(agent);
    }
    await s.call("PATCH", `/agents/${s.talk.agentId}`, { adapterConfig: {
      provider: "pi_rpc", model: "example/first", lifecycleMode: "warm", idleTimeoutMs: 600_000, ...change,
    } });
    await compare(s, reason);
  }, 300_000);

  // Each of these settings is compared by the start, so the page has to compare it too.
  boxIt.each([
    ["the task's own variables", "the task's own agent settings changed"],
    ["the task's own thinking level", null],
    ["a command setting of the sandbox", "the agent now works in another environment"],
    ["the sandbox's size", null],
    ["another sandbox environment", "the agent now works in another environment"],
  ] as const)("changed before reading: %s", async (setting, reason) => {
    const s = await brokenOff("task", "broken", "broken"), { db, issueId, agentId } = s.talk;
    const box = eq(environments.name, `Box ${issueId}`), [here] = await db.select().from(environments).where(box);
    const config = (more: Record<string, unknown>) => db.update(environments).set({ config: { ...here!.config, ...more } }).where(box);
    if (setting === "the task's own variables") await s.call("PATCH", `/issues/${issueId}`, { assigneeAdapterOverrides: { adapterConfig: { env: { REGION: "east" } } } });
    if (setting === "the task's own thinking level") await s.call("PATCH", `/issues/${issueId}`, { assigneeAdapterOverrides: { adapterConfig: { piRpcThinkingLevel: "high" } } });
    if (setting === "a command setting of the sandbox") await config({ inlineCommandInputs: true });
    if (setting === "the sandbox's size") await config({ type: "large" });
    if (setting === "another sandbox environment") {
      const id = randomUUID();
      await db.insert(environments).values({ ...here!, id, name: `Other ${id}` });
      await s.call("PATCH", `/agents/${agentId}`, { defaultEnvironmentId: id });
    }
    await compare(s, reason);
  }, 300_000);

  // The native check refuses the saved conversation here. The page can only say that a new one may come; the line names no cause either.
  boxIt.each(["ask mode", "Plan mode", "tools of an older server", "a turn the provider closed for good"])("changed before reading, asked by the native check: %s", async what => {
    const s = await brokenOff("task", "broken", "broken"), { db, companyId, issueId } = s.talk;
    if (what === "a turn the provider closed for good") await db.update(heartbeatRuns).set({ errorCode: "native_provider_terminal_failed" })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, (await s.runs()).at(-1)!.id)));
    else if (what === "tools of an older server") await db.update(heartbeatRuns).set({
      runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || '{"nativeToolContractFingerprint":"sha256:older"}'::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, (await s.runs()).at(-1)!.id)));
    else await s.call("PATCH", `/issues/${issueId}`, { workMode: what === "ask mode" ? "ask" : "planning" });
    const shown = await s.page(), kept = what === "Plan mode";
    await s.retry();
    await expect.poll(async () => { await s.server.pass(); return (await s.talk.heard()).length; }, { timeout: 120_000 }).toBeGreaterThan(3);
    expect((await s.talk.heard())[3]!.thread === s.first, await s.report()).toBe(kept);
    expect(shown.retryConversation).toEqual(kept ? undefined : warning(null));
  }, 300_000);

  boxIt("the company's own AI account, nobody else there: silent, and the same conversation", async () => {
    await compare(await brokenOff("shared account", "broken", "broken"), null);
  }, 300_000);

  boxIt("a colleague wrote into the running turn on the company's own AI account: the page says so", async () => {
    await compare(await brokenOff("steered", "broken"), "the saved conversation was for a different person");
  }, 300_000);
});
