// Fork: a person presses Stop on a run, and its provider has just cut the turn off by itself. The run ends as cancelled, by nobody. The regular pass
// over assigned work must not take that work up again: a person has stopped it. The records are the ones that the board's Stop route leaves then.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, vi } from "vitest";
import { heartbeatRuns, personStopReceipts } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a Stop that met the end of a turn which its provider cut off", () => {
  const h = createAttentionServiceHarness();
  const pressedAt = () => new Date(Date.now() - 10 * 60_000).toISOString(), person = "person-who-stopped", attemptId = randomUUID();
  const cut = () => ({ cancellation: { reason: "Execution stopped without a recorded cancellation request: Native session cancelled", source: "unknown",
    expected: false, initiator: { type: "system" }, recordedAt: pressedAt() } });
  let companies = 0;

  /** What the pass does with a task whose last run ended like this, three minutes and more ago. */
  async function pass(status: string, result: Record<string, unknown>, receipt = false, press = false) {
    const prefix = `P${++companies}`, { companyId, workerId } = await h.seedCompany(prefix);
    const issueId = await h.insertIssue({ companyId, identifier: `${prefix}-1`, title: "Stopped work", status: "in_progress", assigneeAgentId: workerId });
    const ended = new Date(Date.now() - 10 * 60_000), runId = randomUUID();
    await h.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, invocationSource: "automation", status, runtimeMode: "native", nativeIssueId: issueId,
      errorCode: status === "cancelled" ? "cancelled" : null, startedAt: new Date(ended.getTime() - 60_000), finishedAt: ended, createdAt: new Date(ended.getTime() - 60_000),
      contextSnapshot: { issueId, taskId: issueId }, resultJson: result });
    if (receipt) await h.db.insert(personStopReceipts).values({ runId });
    if (press) {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: person, companyIds: [companyId], isInstanceAdmin: true } as never; next(); });
      app.use("/api", agentRoutes(h.db));
      app.use(errorHandler);
      const answer = await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({});
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    }
    const enqueueWakeup = vi.fn(async () => null);
    const checked = await assignedWorkSweep(h.db, { enqueueWakeup } as never).checkIssue({ companyId, issueId } as never) as { verdict: unknown } | null;
    expect((await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status).toBe(status);
    return { verdict: checked?.verdict, woken: enqueueWakeup.mock.calls.length };
  }

  it.each([
    ["one server, the Stop held for a turn that didn't come", { personStop: { requestedAt: pressedAt(), userId: person }, personStopHeld: { pressedAt: pressedAt(), userId: person } }],
    ["one server, the Stop came after the result", { personStop: { requestedAt: pressedAt(), userId: person, afterResult: true } }],
    ["the Stop found no turn any more and left its receipt", {}, true],
    ["several servers, the Stop's interrupt found no turn any more", { personStopAttempts: [{ attemptId, turnId: "turn-1", state: "no_turn" }],
      personStopPresses: [{ pressId: randomUUID(), userId: person, pressedAt: pressedAt(), requestId: null, target: "turn", attemptId }] }],
  ] as [string, Record<string, unknown>, boolean?][])("leaves the work stopped: %s", async (_name, stop, receipt) => {
    expect(await pass("cancelled", { ...cut(), ...stop }, receipt)).toEqual({ verdict: { kind: "ok", clause: "waiting", reason: "user_stop" }, woken: 0 });
  });

  it("leaves the work stopped: the Stop reached the server just after the run had ended", async () => {
    expect(await pass("cancelled", cut(), false, true)).toEqual({ verdict: { kind: "ok", clause: "waiting", reason: "user_stop" }, woken: 0 });
  });

  it.each([
    ["nobody pressed Stop", "cancelled", cut()],
    ["messages of an earlier Stop came back, and that is no Stop", "cancelled", { ...cut(), personStop: { requestedAt: pressedAt(), userId: person, pending: [], returned: [randomUUID()] } }],
    ["the turn ended as it should, and the press found no turn", "succeeded", {}, true],
  ] as [string, string, Record<string, unknown>, boolean?][])("goes on as before: %s", async (_name, status, result, receipt) => {
    // After a turn that ended well the pass has another way to go on, not this wake.
    expect(await pass(status, result, receipt)).toMatchObject({ verdict: { kind: "violation" }, woken: status === "cancelled" ? 1 : 0 });
  });
});
