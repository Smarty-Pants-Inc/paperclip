// Real heartbeat, PostgreSQL and Runner; the external provider refuses one model and answers the other.
import { randomUUID } from "node:crypto";
import { agents, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { aiConnectionService } from "../services/ai-connections.js";
import { setWorkHold } from "../services/heartbeat/connection-wait.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { piConversationFixture } from "./helpers/pi-crash-continuation.fork.js";

const original = "paperclip/gpt-6.1-sol", replacement = "paperclip/claude-opus-5-5";
let own: string, next: string;
const open = piConversationFixture(undefined, async (db, _url, { companyId, owner, agentId }) => {
  const connect = (provider: "openai" | "anthropic") => aiConnectionService(db).save(companyId, owner, {
    provider, method: "api_key", ownership: "shared", name: provider, agentIds: [], allAgents: true,
    routing: { kind: "gateway", protocol: provider === "openai" ? "responses" : "messages", auth: "bearer",
      baseUrl: `http://127.0.0.1:9/${provider}`, models: [] },
  }, `made-up-${provider}-${randomUUID()}`);
  const first = await connect("openai"), second = await connect("anthropic");
  own = first.connectionId;
  next = second.connectionId;
  await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: original, lifecycleMode: "per_turn" },
    runtimeConfig: { aiConnection: { mode: "shared", provider: "openai", method: "api_key", connectionId: own, grantId: first.grantId } },
  }).where(eq(agents.id, agentId));
  await instanceSettingsService(db).updateGeneral({ modelAfterRefusal: { [companyId]: [
    { from: original, to: replacement, effort: "high", connectionId: next, contextWindow: 200_000 }] } });
}, "example-turn-");

it("starts while only the agent's own connection is on hold, and waits for the one it uses", async () => {
  vi.stubEnv("HEARTBEAT_SCHEDULER_ENABLED", "false");
  onTestFinished(() => { vi.unstubAllEnvs(); });
  const t = await open();
  const hold = (id: string, enabled: boolean) => setWorkHold(t.db, t.companyId, id, enabled, t.owner);
  const continueTask = async () => {
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    return t.wake();
  };
  // A fresh conversation can move even if the provider does not report its context size.
  await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
  t.edits.refusedModel = original;
  await t.refusing({ calls: ["read_report"] });
  await t.wake();
  await t.drain();
  expect(await t.askedModels()).toEqual([original, original, replacement]);
  await hold(own, true);
  expect((await continueTask()).at(-1)).toMatchObject({ status: "succeeded", contextSnapshot: { aiConnection: { connectionId: next } } });
  await hold(own, false);
  await hold(next, true);
  const before = await t.inputs();
  expect((await continueTask()).at(-1)).toMatchObject({ status: "scheduled_retry", errorCode: "connection_on_hold", scheduledRetryAt: null });
  expect(await t.inputs()).toHaveLength(before.length);
  await hold(next, false);
  await t.heartbeat.promoteDueScheduledRetries(new Date());
  expect((await t.drain()).at(-1)).toMatchObject({ status: "succeeded", contextSnapshot: { aiConnection: { connectionId: next } } });
  expect(await t.inputs()).toHaveLength(before.length + 1);
}, 120_000);
