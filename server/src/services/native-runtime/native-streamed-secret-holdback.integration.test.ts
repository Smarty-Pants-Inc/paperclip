import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";
import { formatNativeRunLogEvent } from "./native-run-log-export.js";
import { redactCanonicalNativeRunLogChunk } from "../heartbeat/run-log.js";
import { redactEventPayload, redactSensitiveText } from "../../redaction.js";
import { redactCommandText } from "@paperclipai/adapter-utils";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// Streamed output reaches the server as item.delta events. A secret the pattern masker finds only by its name and value
// together, or as a whole token, can be split across two deltas; each piece alone matches nothing. The port holds the
// end of each delta back until the next one or the item's end, and masks the joined text.
suite("streamed output split across deltas", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), contractId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-streamed-holdback-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Stream", issuePrefix: `S${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Stream", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA,
      policyVersion: "stream", risk: "low", completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "stream", criteria: [] }, canonicalSha256: "stream", createdByActorType: "system", createdByActorId: "test" });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });

  /** Streams `chunks` as one item's deltas through the real port, then completes the item; reads back what is stored,
   * what the events route serves and what the run log writes. */
  async function stream(chunks: string[], secrets: string[] = [], end: "item" | "interrupted" | "cancelled" = "item") {
    const runId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      nativeSessionId: sessionId, runnerInstanceId: runnerId, completionContractId: contractId, completionContractSha256: "stream",
      contextSnapshot: { issueId } });
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId, completionContractId: contractId,
      completionContractSha256: "stream", sourceInstanceId: runnerId, controlPlaneSourceInstanceId: `stream-${runId}` }, { secrets });
    await port.openRun({ identity: { companyId, issueId, runId, agentId, sessionId }, backendKind: "mock", sourceInstanceId: runnerId });
    const event = (seq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
      schema: "paperclip.prp.event.v1", sourceEventId: `${runId}:${seq}`, sourceSeq: seq, sourceInstanceId: runnerId, sourceKind: "runner",
      runId, normalizedSessionId: sessionId, turnId: "turn-1", itemId: "item-1", eventType, schemaVersion: 1, priority: 1,
      emittedAt: new Date().toISOString(), payload });
    let seq = 0;
    for (const text of chunks) await port.appendEvent(event(++seq, "item.delta", { itemId: "item-1", kind: "commandExecution", text }));
    if (end === "item") await port.appendEvent(event(++seq, "item.completed", { itemId: "item-1", kind: "commandExecution",
      item: { id: "item-1", type: "commandExecution", status: "completed" } }));
    else await port.appendEvent({ ...event(++seq, end === "interrupted" ? "turn.interrupted" : "turn.cancelled", {}), itemId: undefined });
    const rows = (await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)))
      .sort((left, right) => Number(left.seq) - Number(right.seq));
    const prp = (payload: unknown) => (payload as { prpEvent?: { payload?: Record<string, unknown> } }).prpEvent?.payload ?? {};
    const streamed = (payload: Record<string, unknown>) => [
      typeof payload.text === "string" ? payload.text : "",
      // The held end of the stream, released in the terminal event's outputTails.
      ...(Array.isArray(payload.outputTails)
        ? payload.outputTails.map(tail => String((tail as { payload?: { text?: unknown } }).payload?.text ?? "")) : []),
    ].join("");
    return {
      stored: rows.map(row => streamed(prp(row.payload))).join(""),
      served: rows.map(row => streamed(prp(redactEventPayload(row.payload as Record<string, unknown>)))).join(""),
      logged: rows.map(row => redactCanonicalNativeRunLogChunk(
        formatNativeRunLogEvent((row.payload as { prpEvent: PrpEvent }).prpEvent),
        { redactIdentity: <T>(value: T) => value, currentUser: { enabled: false } })).join(""),
    };
  }
  const splitAt = (text: string, offset: number) => [text.slice(0, offset), text.slice(offset)];

  const VALUE = `SYNTH${"7Q2W9E3R5T7Y1U3I5O7P9A2S4D6F"}`; // 33 characters, as in the reported run
  const assignment = `export AWS_SECRET_ACCESS_KEY="${VALUE}"\nnext step\n`;
  it.each([
    ["inside the name", assignment.indexOf("SECRET") + 3],
    ["after the equals sign", assignment.indexOf("=") + 1],
    ["after the opening quote", assignment.indexOf("\"") + 1],
    ["inside the value (9 characters in)", assignment.indexOf(VALUE) + 9],
    ["before the closing quote", assignment.indexOf(VALUE) + VALUE.length],
  ])("masks a secret assignment split %s", async (_case, offset) => {
    const read = await stream(splitAt(assignment, offset));
    for (const copy of [read.stored, read.served, read.logged]) {
      expect(copy).not.toContain(VALUE.slice(0, 9));
      expect(copy).not.toContain(VALUE.slice(9));
    }
    expect(read.stored).toContain("next step");
  }, 60_000);

  it.each([
    ["a bearer token", "curl -H 'Authorization: Bearer SYNTHrRa7H6YK4i9GEQVOlBDiXz' https://example.test\n", "SYNTHrRa7H6YK4i9GEQVOlBDiXz"],
    ["a GitHub token", "token ghp_Ab3dE5gH7jK9mN1pQ3rS5tV7wX9yZ1bC3dE5 set\n", "ghp_Ab3dE5gH7jK9mN1pQ3rS5tV7wX9yZ1bC3dE5"],
  ])("masks %s split in the middle", async (_case, line, token) => {
    const read = await stream(splitAt(line, line.indexOf(token) + 9));
    for (const copy of [read.stored, read.served, read.logged]) expect(copy).not.toContain(token.slice(9));
  }, 60_000);

  it("keeps a registered value masked when it is split", async () => {
    const registered = "synthetic-registered-tool-value-3k9z";
    const line = `value ${registered} used\n`;
    const read = await stream(splitAt(line, line.indexOf(registered) + 10), [registered]);
    expect(read.stored).not.toContain(registered.slice(10));
    expect(read.stored).not.toContain(registered.slice(0, 10));
  }, 60_000);

  // A stop or pause mid-stream ends the turn: the held end is released, masked, so the part-written answer stays whole.
  it.each(["interrupted", "cancelled"] as const)("releases the held end, masked, when the turn is %s mid-stream", async (end) => {
    const chunks = ["Partial answer so far: export AWS_SECRET_ACCESS_KEY=\"SYNTH7Q2W", "9E3R5T7Y1U3I5O7P9A2S4D6F\" and then the wor"];
    const read = await stream(chunks, [], end);
    expect(read.stored).not.toContain("SYNTH7Q2W");
    expect(read.stored).not.toContain("9E3R5T7Y1U3I5O7P9A2S4D6F");
    expect(read.stored.startsWith("Partial answer so far: export AWS_SECRET_ACCESS_KEY=")).toBe(true);
    expect(read.stored.endsWith(" and then the wor")).toBe(true);
  }, 60_000);

  // The server's pattern masker runs the shared command masker (adapter-utils redactCommandText) on every text. It must
  // keep masking every assignment the shared one masks, so streamed text joined here is masked by the same rules.
  it("masks every secret assignment the shared command masker masks", () => {
    const names = ["API_KEY", "APIKEY", "ACCESS_TOKEN", "AUTH_TOKEN", "TOKEN", "AUTHORIZATION", "AUTHORIZATION_CODE", "BEARER", "SECRET",
      "SECRETS", "PASSWD", "PASSWORD", "PASSWORDS", "CREDENTIAL", "CREDENTIALS", "JWT", "PRIVATE_KEY", "COOKIE", "CONNECTIONSTRING",
      "AWS_SECRET_ACCESS_KEY", "GITHUB_TOKEN_PROD", "DB_PASSWORD_STAGING", "client_secret", "api-key"];
    let sharedMasked = 0;
    for (const name of names) {
      const line = `export ${name}="SYNTH7Q2W9E3R5T7Y1U3" && run`;
      if (redactCommandText(line, "***REDACTED***").includes("SYNTH7Q2W9E3R5T7Y1U3")) continue;
      sharedMasked++;
      expect(redactSensitiveText(line), name).not.toContain("SYNTH7Q2W9E3R5T7Y1U3");
    }
    expect(sharedMasked).toBeGreaterThanOrEqual(names.length - 2);
  });

  it("streams ordinary output unchanged when joined, including a word split at the item's end", async () => {
    const chunks = ["Building the pro", "ject now.\nAll 12 checks pass", "ed; see https://example.test/runs/42 for de", "tails and a long-wor", "d-at-the-end"];
    const read = await stream(chunks);
    expect(read.stored).toBe(chunks.join(""));
  }, 60_000);
});
