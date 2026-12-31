import { renameSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { AskUserQuestionsInteraction } from "@paperclipai/shared";
import { startServer, terminal, until, type Server } from "./helpers/real-server.fork.js";

// Real authenticated server, PostgreSQL and Runner. Only the Codex endpoint is scripted.
// Each new task gets a mixed choice/text form; the server owns its two-minute expiry.
describe("native question handoff", () => {
  let server: Server;
  beforeAll(async () => { server = await startServer(); }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  it.each(["Stop", "expiry"])("keeps Other and delivers the answer after %s", async (reason) => {
    const { avery, agents, companyId, providerDir } = server;
    const ask = join(providerDir, "ASK");
    writeFileSync(ask, "");
    const { id } = await avery("create task", "POST", `/api/companies/${companyId}/issues`, {
      title: `Choose deployment target (${reason})`, status: "todo", assigneeAgentId: agents.perTurn,
    });
    const task = `/api/issues/${id}`;
    const cards = () => avery<AskUserQuestionsInteraction[]>("list cards", "GET", task + "/interactions");
    const runs = () => avery<{ runId: string; status: string }[]>("list runs", "GET", task + "/runs");
    const live = await until("the live question", async () => (await cards()).find(card =>
      card.kind === "ask_user_questions" && card.status === "pending" && card.continuationPolicy === "none"));
    renameSync(ask, ask + "-" + reason);
    const runId = live.sourceRunId;
    if (reason === "Stop") await avery("press Stop", "POST", `/api/heartbeat-runs/${runId}/cancel`, {});
    const run = await until("the question run to end", async () =>
      (await runs()).find(row => row.runId === runId && terminal.includes(row.status)), 240_000);
    const events = (source: string) => avery<Array<{
      eventType: string; payload: { prpEvent?: { payload: { text?: string; reason?: string } } };
    }>>("read run events", "GET", `/api/heartbeat-runs/${source}/events?limit=1000`);
    const result = await avery("read question run", "GET", `/api/heartbeat-runs/${runId}`);
    console.info(reason, runId, run.status, result.errorCode);
    expect(run.status, result.error).toBe(reason === "Stop" ? "cancelled" : "succeeded");
    const pending = (await cards()).filter(card => card.status === "pending");
    expect(pending).toHaveLength(1);
    // Stop revokes writes: the original stored card survives. Expiry replaces it.
    const card = pending[0]!;
    expect(card).toMatchObject({ sourceRunId: runId, continuationPolicy: reason === "Stop" ? "none" : "wake_assignee",
      payload: { runtimeRequestId: live.payload.runtimeRequestId } });
    expect(card.id === live.id).toBe(reason === "Stop");
    const textId = reason === "Stop" ? "paperclip_text_answer" : "__paperclip_text__";
    expect(card.payload.questions).toMatchObject([
      { id: "environment", options: expect.arrayContaining([expect.objectContaining({ id: "option-1", label: "Staging" })]) },
      { id: "regions", options: expect.arrayContaining([expect.objectContaining({ label: "Other", freeText: true })]) },
      { id: "notes", options: [{ id: textId, freeText: true }] },
    ]);
    const answers = [
      { questionId: "environment", optionIds: ["option-1"] },
      { questionId: "regions", optionIds: [], otherText: "North lab" },
      { questionId: "notes", optionIds: [textId], otherText: "Only after lunch" },
    ];
    await avery("answer card", "POST", `${task}/interactions/${card.id}/respond`, { answers });
    const next = await until("the answer run", async () =>
      (await runs()).find(row => row.runId !== runId && terminal.includes(row.status)), 60_000);
    console.info("answer", next.runId, next.status);
    expect(next.status).toBe("succeeded");
    const submitted = (await events(next.runId)).find(event => event.eventType === "turn.submitted");
    const envelope = JSON.parse(submitted!.payload.prpEvent!.payload.text!);
    expect(envelope.interactionResponses).toMatchObject([{ interactionId: card.id }]);
    expect(envelope.interactionResponses[0].response.result.answers).toEqual(answers);

    // The HTTP Stop can report cancelled before the executor processes the expiry.
    // A thrown handoff leaves no provider terminal even though the run looks cancelled.
    const original = await events(runId!);
    expect(original.find(event => event.eventType === "runtime_request.expired")?.payload.prpEvent?.payload.reason)
      .toBe(reason === "Stop" ? "provider_process_lost" : "durable_handoff");
    expect(original.map(event => event.eventType)).toContain("turn.cancelled");
  }, 540_000);
});
