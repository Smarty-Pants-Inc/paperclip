import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, desc, eq, isNotNull } from "drizzle-orm";
import { expect, it } from "vitest";
import { completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueQuestionResponseDeliveries, issueThreadInteractions } from "@paperclipai/db";
import type { AskUserQuestionsInteraction } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { resolveQualifiedAcpxProfile, type PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { buildQuestionResponseDeliveryEnvelope, questionResponseDeliveryValues } from "../question-response-delivery.js";
import { readNativePlanWait } from "./native-plan-wait.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { runnerApplicationFrontier } from "./runner-turn-frontier.js";

const codex = new URL("../../../../packages/paperclip-runner/src/drivers/codex/", import.meta.url);
const { makeDriver, FakeCodexTransport, WORKSPACE } = await import(new URL("codex-app-server-driver.test-support.ts", codex).href);
const { withRunnerDelivery } = await import(new URL("app-server-transport.ts", codex).href);

describeEmbeddedPostgres("restart after appending a turn end but before saving the next checkpoint", () => {
  const fixture = nativeRestartFixture();
  it.each(["completed", "interrupted", "failed", "cancelled", "live"])("keeps one durable end: %s", async state => {
    const { db, issueId, runId, native, preparedProfile } = await fixture.seedRun(state);
    const { companyId, agentId, temporary } = fixture.current;
    const { runnerInstanceId: sourceInstanceId, normalizedSessionId } = native;
    const binding = { companyId, agentId, issueId, runId };
    const identity = { ...binding, sessionId: normalizedSessionId };
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.id, run!.completionContractId!));
    const model = "gpt-5.6-luna[context=272k,reasoning=medium,fast=false]";
    const provider = { kind: "acpx", agent: "cursor", mode: "plan", model, profile: resolveQualifiedAcpxProfile("cursor", model) };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...preparedProfile, nativeExecutionInput: { binding, provider,
      session: { normalizedSessionId }, completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, contract: contract!.contractJson } } } })
      .where(eq(heartbeatRuns.id, runId));

    // Seed an answered plan as the first four transcript events. Only the external provider is scripted.
    const plan = `plan-${"b".repeat(64)}`;
    const input = { schema: "paperclip.question_set.v1", questions: [{ id: plan, prompt: "Print the cover?", required: true,
      answerMode: "single_select", options: ["accept", "reject", "cancel"].map(id => ({ id, label: id })) }] };
    const turnId = "turn-1", requestId = "request";
    const [row] = await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId: runId, createdByAgentId: agentId,
      kind: "ask_user_questions", status: "answered", continuationPolicy: "none", resolvedByUserId: "reader", resolvedAt: new Date(),
      idempotencyKey: `paperclip-runner-question:${runId}:${requestId}`, payload: { runtimeRequestId: requestId, questionSet: input },
      result: { version: 1, answers: [{ questionId: plan, optionIds: ["accept"] }] } } as typeof issueThreadInteractions.$inferInsert).returning();
    const interaction = row as unknown as AskUserQuestionsInteraction;
    await db.insert(issueQuestionResponseDeliveries).values({ ...questionResponseDeliveryValues(interaction),
      targetRunId: runId, targetTurnId: turnId, status: "delivered", deliveryMode: "steered", acknowledgedAt: new Date() });
    const tool = { schema: "paperclip.tool.execution.v1", executionId: "cover", transport: "builtin", operation: "execute" };
    let highWater = 0;
    for (const [eventType, payload] of [
      ["runtime_request.created", { request: { schema: "paperclip.runtime_request.v2", status: "pending", type: "input",
        requestKind: "runtime", requestId, turnId, itemId: "cover", input,
        origin: { provider: "cursor", method: "cursor/create_plan", adapter: "acpx-runtime-sidecar" } } }],
      ["tool.execution.started", { ...tool, status: "running" }],
      ["runtime_request.resolved", { requestId, turnId, action: "submit", response: buildQuestionResponseDeliveryEnvelope(interaction).response }],
      ["tool.execution.completed", { ...tool, status: "completed" }],
    ] as const) {
      const sourceSeq = ++highWater, sourceEventId = `${sourceInstanceId}:${runId}:${sourceSeq}`;
      const prpEvent = { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", runId, sourceInstanceId,
        sourceSeq, sourceEventId, normalizedSessionId, turnId, emittedAt: new Date().toISOString(), eventType, payload };
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
        nativeSource: { sourceInstanceId, sourceSeq, sourceEventId, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    }

    const options = { runnerInstanceId: sourceInstanceId, now: () => new Date() };
    const original = await makeDriver([new FakeCodexTransport()], options).openSession({ runId, normalizedSessionId, workingDirectory: WORKSPACE });
    await original.startTurn({ message: { role: "user", text: "Check the cover." } });
    const checkpoint = join(fixture.current.runtimeRoot, runId + "-active.json");
    await writeFile(checkpoint, JSON.stringify(await original.snapshot()), { flag: "wx" });
    await original.close({ reason: "done" });
    const status = state === "live" ? "completed" : state;
    const delivery = { sourceEventId: "runner:32", sourceSeq: 32 };
    const ends = async (client: typeof db) => (await client.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)))
      .filter(e => e.eventType === `turn.${status}`).map(e => e.sourceEventId);
    async function consume(client: typeof db, restart: boolean) {
      const transport = new FakeCodexTransport();
      transport.readResponse = { thread: { id: "thread-1", sessionId: "provider-session-1", cwd: WORKSPACE, turns: [{ id: turnId, status: "inProgress", items: [] }] } };
      const port = new PaperclipControlPlanePort(client, { ...identity, sourceInstanceId, controlPlaneSourceInstanceId: `${sourceInstanceId}:control`,
        completionContractId: contract!.id, completionContractSha256: contract!.canonicalSha256 });
      await port.openRun({ identity, backendKind: "runner", sourceInstanceId });
      const frontier = await runnerApplicationFrontier(client, binding, sourceInstanceId);
      const [last] = await client.select({ seq: heartbeatRunEvents.sourceSeq }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.sourceInstanceId, sourceInstanceId),
          isNotNull(heartbeatRunEvents.sourceSeq))).orderBy(desc(heartbeatRunEvents.sourceSeq)).limit(1);
      const snapshot = JSON.parse(await readFile(checkpoint, "utf8"));
      expect(snapshot.activeTurnId).toBe(turnId);
      const session = (await makeDriver([transport], options).recoverSession({ ...snapshot, lastSourceSequence: last!.seq })).session!;
      try {
        expect((await session.snapshot()).activeTurnId).toBe(turnId);
        if (restart && state !== "live") expect(frontier).toMatchObject(delivery);
        if (!restart && state === "live") return;
        transport.queue.push(withRunnerDelivery({ method: "turn/completed", params: { threadId: "thread-1", turn: { id: turnId, status, items: [] } } },
          frontier?.sourceSeq === delivery.sourceSeq ? frontier : delivery));
        for await (const event of session.events() as AsyncIterable<PrpEvent>) {
          const receipt = await port.appendEvent(event);
          if (event.eventType === `turn.${status}`) return { id: event.sourceEventId, disposition: receipt.disposition };
        }
        throw new Error("Session ended without a terminal");
      } finally {
        await session.close({ reason: "done" });
      }
    }
    const first = await consume(db, false);
    expect(await ends(db)).toEqual(first ? [first.id] : []);
    if (state === "live") expect(await readNativePlanWait(db, binding)).toBeNull();
    // No newer session checkpoint: a fresh controller must use the still-active one.
    const second = createDb(temporary.connectionString);
    const next = await consume(second, true);
    // Also run this suite with native-plan-wait.ts from the preceding release.
    const proof = await readNativePlanWait(second, binding);
    const end = first?.id ?? next!.id;
    expect({ ends: await ends(second), next, wait: proof?.source.terminalEventId }).toEqual({
      ends: [end], next: { id: end, disposition: first ? "duplicate" : "committed" },
      wait: status === "completed" ? end : undefined,
    });
  });
});
