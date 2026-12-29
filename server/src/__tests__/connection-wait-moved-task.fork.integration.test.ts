// A task that the server moved to another connection of the company after a refusal waits for that one, not for its agent's own.
import { randomUUID } from "node:crypto";
import { agents, heartbeatRuns } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { aiConnectionService } from "../services/ai-connections.js";
import { setWorkHold } from "../services/heartbeat/connection-wait.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { settingsChangeFixture, support } from "./helpers/settings-change-conversation.fork.js";

const OPENAI = "paperclip/gpt-6.1-sol", CLAUDE = "paperclip/claude-opus-5-5";

describe.runIf(support.supported)("a hold and a task that left its agent's connection", () => {
  const { seed, expectStarted } = settingsChangeFixture();

  it("starts while only the agent's own connection is on hold, and waits for the one it uses", async () => {
    const t = await seed({ bindAgent: false, model: OPENAI, envKey: "PAPERCLIP_AI_PROVIDER_KEY" });
    const connect = async (provider: "openai" | "anthropic") => {
      const key = `made-up-${randomUUID()}`;
      const saved = await aiConnectionService(t.db).save(t.companyId, t.owner, { provider, method: "api_key", ownership: "shared", name: provider, agentIds: [], allAgents: true,
        routing: { kind: "gateway", protocol: provider === "openai" ? "responses" : "messages", auth: "bearer", baseUrl: `http://127.0.0.1:9/${provider}`, models: [] } }, key);
      return { key, ...saved };
    };
    const own = await connect("openai"), next = await connect("anthropic");
    await t.db.update(agents).set({ runtimeConfig: { aiConnection: { mode: "shared", provider: "openai", method: "api_key",
      connectionId: own.connectionId, grantId: own.grantId } } }).where(eq(agents.id, t.agentId));
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [
      { from: OPENAI, to: CLAUDE, effort: "high", connectionId: next.connectionId, contextWindow: 200_000 }] } });
    t.gate.context = 90_000;
    expectStarted(await t.run(), own.key);
    t.gate.refuses = launch => (launch.provider as { model: string }).model === OPENAI ? "This content was flagged for possible cybersecurity risk." : null;
    t.gate.speaksFirst = "I looked at the files.";
    await t.run();
    expect(t.turns.at(-1)).toMatchObject({ value: next.key });

    await setWorkHold(t.db, t.companyId, own.connectionId, true, t.owner);
    expect((await t.run()).turn).toMatchObject({ value: next.key });
    await setWorkHold(t.db, t.companyId, own.connectionId, false, t.owner);
    await setWorkHold(t.db, t.companyId, next.connectionId, true, t.owner);
    const turns = t.turns.length;
    await t.run();
    const waiting = () => t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.status, "scheduled_retry")));
    expect(await waiting()).toMatchObject([{ errorCode: "connection_on_hold", scheduledRetryAt: null }]);
    expect(t.turns).toHaveLength(turns);
    await setWorkHold(t.db, t.companyId, next.connectionId, false, t.owner);
    await t.heartbeat.promoteDueScheduledRetries(new Date());
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    expect(t.turns).toHaveLength(turns + 1);
    expect(await waiting()).toEqual([]);
  }, 120_000);
});
