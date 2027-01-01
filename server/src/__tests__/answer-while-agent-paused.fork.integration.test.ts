// Fork: a person answers an agent's question while the agent is paused. After Resume the answer starts its turn, although the message that had led to the question
// was read long ago. Real PostgreSQL, heartbeat service, card, answer, Pause and Resume routes; only the provider session is a stand-in.
import { eq, sql } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, issueThreadInteractions } from "@paperclipai/db";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { promoteDeferredWorkIntents } from "../services/work-intent-outbox.js";
import { chatCardTurns } from "./helpers/chat-card-turns.fork.js";
import { describeEmbeddedPostgres, waitForCondition } from "./helpers/native-restart.js";

vi.mock("../services/heartbeat.js", async load => (await import("./helpers/chat-stand-in.fork.js")).withStandIn(await load<typeof import("../services/heartbeat.js")>()));

describeEmbeddedPostgres("a person answers a question while its agent is paused", () => {
  const t = chatCardTurns();
  it.each([["on a task", false, false], ["on a task, and has written something after Pause as well", false, true], ["in a chat", true, false]] as const)("%s: after Resume the answer starts its turn", async (_where, conversation, writes) => {
    const f = await t.chat(conversation);
    let wentOn = false;
    t.play(async turn => {
      if (turn.number === 1) { await turn.card("questions", "Which colour?"); wentOn = true; }
      await turn.final(`Turn ${turn.number} is done.`);
      if (!conversation) await turn.finish(`Turn ${turn.number} is done.`);
    });
    const until = async (what: string, met: () => Promise<boolean>) => waitForCondition(what, met, 40_000).catch(async error => { throw new Error(`${(error as Error).message}: ${await f.dump()}`); });
    await f.send("Ask me for the colour.");
    await until("the agent to have asked", async () => wentOn || t.turns()[0]?.cancelled === true);
    await f.ended();
    const before = t.turns().length, ok = (response: { status: number; body: unknown }) => expect(response.status, JSON.stringify(response.body)).toBeLessThan(300);

    ok(await t.person().post(`/api/agents/${f.agentId}/pause`).send({}));
    const [card] = await t.db().select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId));
    await f.answer(card!.id);
    await questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).sweepPending();
    if (writes) await f.send("Please shut the gate as well.").catch(() => undefined);
    expect(t.turns().length, await f.dump()).toBe(before);

    ok(await t.person().post(`/api/agents/${f.agentId}/resume`).send({}));
    // Resume first tests the agent's program, which a stand-in can't pass. Once it has passed, the server releases what the pause held, and its regular pass starts it.
    await t.db().update(agents).set({ lifecycleState: "ready", lifecycleOperation: null, status: "idle" }).where(eq(agents.id, f.agentId));
    await t.db().transaction(tx => promoteDeferredWorkIntents(tx, { companyId: f.companyId, trigger: "pause_lifted" }));
    await t.heartbeat().resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const given = () => t.turns().slice(before).filter(turn => turn.opening.includes(`"interactionResponses":[{"interactionId":"${card!.id}"`)).length;
    await until("the answer to be brought", async () => given() > 0);
    await f.ended();
    const thrownAway = await t.db().select({ error: agentWakeupRequests.error }).from(agentWakeupRequests)
      .where(sql`${agentWakeupRequests.idempotencyKey} = ${`question-response:${card!.id}`} and ${agentWakeupRequests.status} = 'cancelled'`);
    expect({ given: given(), thrownAway, waiting: await f.waiting() }, await f.dump()).toEqual({ given: 1, thrownAway: [], waiting: 0 });
  }, 120_000);
});
