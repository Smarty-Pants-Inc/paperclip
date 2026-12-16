import { generateKeyPairSync, randomUUID } from "node:crypto";
import { canonicalProviderEventsFromAcpxRuntimeEvent, canonicalProviderEventsFromCodex, canonicalProviderEventsFromOpenCodePart }
  from "@paperclipai/paperclip-runner";
import { openCodeProxyToolNotification } from "../../../../packages/paperclip-runner/src/cli/opencode-proxy-events.js";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { validatePrpEvent, type PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { PaperclipControlPlanePort, TOOL_PROGRESS_OUTPUT_WITHHELD } from "./paperclip-control-plane-port.js";
import { registerRunProtectedText } from "../run-protected-text.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";
import { formatNativeRunLogEvent } from "./native-run-log-export.js";
import { redactCanonicalNativeRunLogChunk } from "../heartbeat/run-log.js";
import { redactEventPayload, redactSensitiveText } from "../../redaction.js";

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
  /** A chunk is a delta's text, a delta of a provider message on the shared item, a tool call starting, or a controller
   * restart: a new port takes the run over (with an empty memory), and the runner may deliver its last event again, as
   * it was or ("changed") with other text under the same id and sequence. */
  type Chunk = string | { text: string; messageId: string } | { tool: string }
    | { restart: true; redeliverLast?: boolean | "changed" | "stored"; legacy?: boolean } | { interrupt: true }
    | { toolOutput: string; execution: string; done?: boolean; truncated?: boolean }
    | { provider: { eventType: string; payload: Record<string, unknown> } };
  async function stream(chunks: Chunk[], secrets: string[] = [], end: "item" | "interrupted" | "cancelled" | "none" = "item",
    protectedTexts: string[] = [], runnerTail?: string, privateKeyPem?: string) {
    const runId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      nativeSessionId: sessionId, runnerInstanceId: runnerId, completionContractId: contractId, completionContractSha256: "stream",
      contextSnapshot: { issueId } });
    const openPort = async () => {
      const opened = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId, completionContractId: contractId,
        completionContractSha256: "stream", sourceInstanceId: runnerId, controlPlaneSourceInstanceId: `stream-${runId}` },
        { secrets, ...(privateKeyPem ? { privateKeyPem } : {}) });
      await opened.openRun({ identity: { companyId, issueId, runId, agentId, sessionId }, backendKind: "mock", sourceInstanceId: runnerId });
      return opened;
    };
    let port = await openPort();
    let last: PrpEvent | undefined;
    // Text the run was given that its output must not repeat: reaches the port's live redactor.
    registerRunProtectedText(runId, protectedTexts);
    const event = (seq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
      schema: "paperclip.prp.event.v1", sourceEventId: `${runId}:${seq}`, sourceSeq: seq, sourceInstanceId: runnerId, sourceKind: "runner",
      runId, normalizedSessionId: sessionId, turnId: "turn-1", itemId: "item-1", eventType, schemaVersion: 1, priority: 1,
      emittedAt: new Date().toISOString(), payload });
    let seq = 0;
    for (const chunk of chunks) {
      if (typeof chunk === "string") {
        await port.appendEvent(last = event(++seq, "item.delta", { itemId: "item-1", kind: "commandExecution", text: chunk }));
      } else if ("restart" in chunk) {
        // Rows stored before source digests: the same rows without them.
        if (chunk.legacy) await db.execute(sql`update heartbeat_run_events set payload = payload - 'paperclipSourceDigest' where run_id = ${runId}`);
        port = await openPort();
        if (chunk.redeliverLast === "stored" && last) {
          // A recovery re-appends the stored event as the port's replay returns it.
          const replayed = await port.replayEvents({ runId, sourceInstanceId: runnerId, afterSourceSeq: 0, limit: 100 });
          await port.appendEvent(replayed.events.find(stored => stored.sourceEventId === last!.sourceEventId)!);
        } else if (chunk.redeliverLast === "changed" && last) {
          // Other text under the same id and sequence (a tool call's output: another value of the same length).
          await port.appendEvent({ ...last, payload: typeof last.payload.output === "string"
            ? { ...last.payload, output: last.payload.output.replaceAll("aaaaaaaaaa", "bbbbbbbbbb") }
            : { ...last.payload, text: "Rewritten text." } });
        } else if (chunk.redeliverLast && last) await port.appendEvent(last);
      } else if ("interrupt" in chunk) {
        await port.appendEvent(last = { ...event(++seq, "turn.interrupted", {}), itemId: undefined });
      } else if ("provider" in chunk) {
        // An event as a provider's normalizer builds it.
        await port.appendEvent(last = { ...event(++seq, chunk.provider.eventType as PrpEvent["eventType"], chunk.provider.payload),
          itemId: undefined });
      } else if ("toolOutput" in chunk) {
        // A running tool call's output as a progress event, or its end with all of its output.
        await port.appendEvent(last = { ...event(++seq, chunk.done ? "tool.execution.completed" : "tool.execution.progressed", {
          schema: "paperclip.tool.execution.v1", executionId: chunk.execution, transport: "process", operation: "execute",
          name: "python3 slow.py", status: chunk.done ? "completed" : "running", output: chunk.toolOutput,
          outputBytes: Buffer.byteLength(chunk.toolOutput), outputTruncated: chunk.truncated === true, outputDigest: null }), itemId: undefined });
      } else if ("tool" in chunk) {
        await port.appendEvent({ ...event(++seq, "tool.execution.started", { schema: "paperclip.tool.execution.v1",
          executionId: chunk.tool, transport: "process", operation: "execute", name: "rg status", status: "running", output: null,
          outputBytes: 0, outputTruncated: false, outputDigest: null }), itemId: undefined });
      } else {
        await port.appendEvent(event(++seq, "item.delta", { itemId: "item-1", kind: "agentMessage", channel: "unknown", text: chunk.text,
          update: { kind: "agentMessage", channel: "progress", providerItemId: chunk.messageId, text: chunk.text, delta: chunk.text } }));
      }
    }
    // The runner's own held end of the item, as it settles it (an outputTails entry on the terminal event).
    const tails = runnerTail === undefined ? {}
      : { outputTails: [{ itemId: "item-1", payload: { itemId: "item-1", kind: "commandExecution", text: runnerTail } }] };
    if (end === "none") {
      // The turn ended in the chunks.
    } else if (end === "item") await port.appendEvent(event(++seq, "item.completed", { itemId: "item-1", kind: "commandExecution",
      item: { id: "item-1", type: "commandExecution", status: "completed" }, ...tails }));
    else await port.appendEvent({ ...event(++seq, end === "interrupted" ? "turn.interrupted" : "turn.cancelled", {}), itemId: undefined });
    const rows = (await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)))
      .sort((left, right) => Number(left.seq) - Number(right.seq));
    const prp = (payload: unknown) => (payload as { prpEvent?: { payload?: Record<string, unknown> } }).prpEvent?.payload ?? {};
    // Held ends of the stream, released as outputTails, come before the event's own text, as the transcript shows them.
    const tailsOf = (payload: Record<string, unknown>) => Array.isArray(payload.outputTails)
      ? payload.outputTails.map(tail => tail as { payload?: { text?: unknown; providerItemId?: unknown } }) : [];
    const streamed = (payload: Record<string, unknown>) => [
      ...tailsOf(payload).map(tail => String(tail.payload?.text ?? "")),
      typeof payload.text === "string" ? payload.text : "",
    ].join("");
    // The text of each provider message, in stored order: its deltas and its own released tails.
    const messages = new Map<string, string>();
    for (const row of rows) {
      const payload = prp(row.payload);
      for (const tail of tailsOf(payload)) {
        const id = String(tail.payload?.providerItemId ?? "");
        messages.set(id, (messages.get(id) ?? "") + String(tail.payload?.text ?? ""));
      }
      if (row.eventType !== "item.delta" || typeof payload.text !== "string") continue;
      const id = String((payload.update as { providerItemId?: unknown } | undefined)?.providerItemId ?? "");
      messages.set(id, (messages.get(id) ?? "") + payload.text);
    }
    const replay = await port.replayEvents({ runId, sourceInstanceId: runnerId, afterSourceSeq: 0, limit: 1_000 });
    return {
      messages,
      rows,
      replayed: replay.events.map(replayed => streamed(replayed.payload as Record<string, unknown>)).join(""),
      replayedEvents: replay.events.map(replayed => replayed.sourceEventId),
      tails: rows.flatMap(row => tailsOf(prp(row.payload))),
      // Every stored event still reads back as a valid protocol event (a replay reads them).
      valid: rows.every(row => validatePrpEvent((row.payload as { prpEvent: unknown }).prpEvent).ok),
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

  // A registered value with an underscore is also a name-like run, held for the pattern masker: when it is the item's
  // last word, its release at the end (the item's, or a stopped turn's) masks it as a known value too.
  it.each(["item", "interrupted", "cancelled"] as const)("masks a registered value held as the last word when the %s ends", async (end) => {
    const registered = "SYNTH_reg_value_9z8y4q";
    const read = await stream(["Done; the value was ", registered], [registered], end);
    for (const copy of [read.stored, read.served, read.logged]) expect(copy).not.toContain(registered);
    expect(read.stored).toBe("Done; the value was ***REDACTED***");
  }, 60_000);

  // A token is held at its prefix, also after a backtick or bracket, and the prefixes are the maskers' shared list.
  it.each([
    ["a Google API key", "key `AIzaSyD3k9QwErTyUiOpAsDfGhJkLzXcVbNm12` here\n", "AIzaSyD3k9QwErTyUiOpAsDfGhJkLzXcVbNm12", 14],
    ["a bracketed Google API key, inside its prefix,", "key (AIzaSyD3k9QwErTyUiOpAsDfGhJkLzXcVbNm12) here\n", "AIzaSyD3k9QwErTyUiOpAsDfGhJkLzXcVbNm12", 2],
    ["a backticked OpenAI key", "use `sk-proj-SYNTHabcdefghijklmnop1234` now\n", "sk-proj-SYNTHabcdefghijklmnop1234", 9],
    ["a backticked AWS key id", "use `AKIASYNTH1234567ABCD` now\n", "AKIASYNTH1234567ABCD", 6],
  ])("masks %s split mid-token", async (_case, line, token, offset) => {
    const read = await stream(splitAt(line, line.indexOf(token) + offset));
    for (const copy of [read.stored, read.served, read.logged]) {
      expect(copy).not.toContain(token.slice(0, offset));
      expect(copy).not.toContain(token.slice(offset));
    }
    // As the whole line is masked.
    expect(read.stored).toBe(redactSensitiveText(line));
  }, 60_000);

  // A long single-line value (a key file's private_key) is longer than one held run: its line is held to its end.
  it("masks a 2 KB private_key line split across deltas", async () => {
    const body = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7".repeat(40);
    const line = `{"type": "service_account", "private_key": "-----BEGIN PRIVATE KEY-----\\n${body}\\n-----END PRIVATE KEY-----\\n", "client_email": "bot@example.test"}\n`;
    expect(line.length).toBeGreaterThan(2_000);
    const chunks = [line.slice(0, 60), line.slice(60, 700), line.slice(700, 1_500), line.slice(1_500)];
    const read = await stream([...chunks, "Done.\n"]);
    for (const copy of [read.stored, read.served, read.logged]) {
      expect(copy).not.toContain("MIIEvQIBADAN");
      expect(copy).not.toContain(body.slice(700, 760));
    }
    expect(read.stored).toBe('{"type": "service_account", "private_key": "***REDACTED***", "client_email": "bot@example.test"}\nDone.\n');
  }, 60_000);

  // Ordinary text before the start of a known value is text: only the known start follows the known-value rule (kept
  // under 8 characters, else marked).
  it.each(["item", "cancelled"] as const)("keeps ordinary text held before a known value's start when the %s ends", async (end) => {
    const registered = "status-token-9f8e7d6c";
    const short = await stream(["Run finished. See check_status"], [registered], end);
    expect(short.stored).toBe("Run finished. See check_status");
    const long = await stream(["Run finished. See check_status-tok"], [registered], end);
    expect(long.stored).toBe("Run finished. See check_***REDACTED***");
  }, 60_000);

  // A sensitive value longer than the hold's bound fails closed: the name is kept, the value marked, and the rest of
  // its line masked as it arrives; the next line is streamed as usual.
  it("marks a sensitive value longer than the hold's bound", async () => {
    const jwt = `eyJhbGciOiJIUzI1NiJ9.${"eyJzdWIiOiJTWU5USCJ9".repeat(1_000)}.SIGsynthABCDEFGHIJKLMNOP`;
    const line = `Authorization: Bearer ${jwt} trailing\n`;
    const read = await stream([line.slice(0, 30), line.slice(30, 9_000), line.slice(9_000, 18_000), line.slice(18_000), "Next line.\n"]);
    for (const copy of [read.stored, read.served, read.logged]) {
      expect(copy).not.toContain("eyJzdWIiOiJTWU5USCJ9");
      expect(copy).not.toContain("SIGsynth");
    }
    expect(read.stored).toBe("Authorization:***REDACTED*** trailing\nNext line.\n");
  }, 60_000);

  // Past the bound only the value is dropped: the rest of a long line (minified JSON or JavaScript) streams as usual.
  // A word that only contains a hint is no sensitive name: its line is not held, so a long line streams unchanged.
  it.each([
    ['{"tokenCount": 12, '],
    ["const keyboard={layout:1}, "],
    ["Author: Sam Writer, "],
  ])("streams a long line with %s unchanged", async (head) => {
    const fields = Array.from({ length: 1_200 }, (_, index) => `"field${index}": "value${index}"`).join(", ");
    const line = `${head}${fields}, "end": "kept"}\n`;
    expect(line.length).toBeGreaterThan(17_000);
    const pieces = Array.from({ length: Math.ceil(line.length / 4_000) }, (_, index) => line.slice(index * 4_000, (index + 1) * 4_000));
    const read = await stream([...pieces, "Next.\n"]);
    expect(read.stored).toBe(`${line}Next.\n`);
  }, 60_000);

  // A separate fault of the bound: past 16 KB only a sensitive name's value is dropped, and the rest of its line (minified
  // JSON or JavaScript) streams as usual.
  it.each([
    // The marker stands for the value and its opening quote.
    ["an upper-case environment name", 'export API_TOKEN="SYNTHtok123456789", ', 'export API_TOKEN=***REDACTED***", '],
    ["a password field", '{"password": "hunterSYNTH2", ', '{"password":***REDACTED***", '],
  ])("keeps the rest of a line past the bound after %s", async (_case, head, masked) => {
    const fields = Array.from({ length: 1_200 }, (_, index) => `"field${index}": "value${index}"`).join(", ");
    const line = `${head}${fields}, "end": "kept"}\n`;
    expect(line.length).toBeGreaterThan(17_000);
    const pieces = Array.from({ length: Math.ceil(line.length / 4_000) }, (_, index) => line.slice(index * 4_000, (index + 1) * 4_000));
    const read = await stream([...pieces, "Next.\n"]);
    for (const copy of [read.stored, read.served, read.logged]) expect(copy).not.toContain("hunterSYNTH2");
    expect(read.stored).toBe(`${masked}${fields}, "end": "kept"}\nNext.\n`);
  }, 60_000);

  // An escaped value (a JSON string inside a JSON string) past the bound ends at its escaped closing quote. A delta that ends
  // right after that quote's backslash leaves the quote to the next delta: the value still ends there, and the rest of the
  // line is kept.
  it.each([
    ["the escaped closing quote", '\\"'],
    ["an escape inside the value", '\\\\'],
  ])("keeps the rest of a line past the bound when a delta ends after the backslash of %s", async (_case, escape) => {
    const value = `${"x".repeat(16_400)}${escape === '\\"' ? "" : `${escape}y`}`;
    const line = `{"config": "{\\"password\\": \\"${value}\\"}", "status": "kept", "next": "also kept"}\n`;
    const backslash = line.indexOf('\\"}"');
    const cut = escape === '\\"' ? backslash + 1 : line.indexOf(escape) + 1;
    const read = await stream([line.slice(0, 8_000), line.slice(8_000, cut), line.slice(cut), "Next.\n"]);
    for (const copy of [read.stored, read.served, read.logged]) expect(copy).not.toContain("x".repeat(64));
    expect(read.stored).toBe('{"config": "{\\"password\\":***REDACTED***\\"}", "status": "kept", "next": "also kept"}\nNext.\n');
  }, 60_000);

  // Past the bound the value is dropped up to a delimiter. A registered value the drop stops inside (at its space) is
  // dropped to its end: no part of it is emitted, as the known-value hold never emits one.
  it.each([
    ["split inside the value", (line: string) => [line.slice(0, 16_000), line.slice(16_000, 16_420), line.slice(16_420, 16_440), line.slice(16_440)]],
    ["split before the value", (line: string) => [line.slice(0, 16_000), line.slice(16_000, 16_405), line.slice(16_405, 16_430), line.slice(16_430)]],
  ] as const)("drops a registered value the bound's drop stops inside, %s", async (_case, split) => {
    const registered = "synthetic registered tail-SYNTH-9f3k";
    const line = `password=${"x".repeat(16_400)}${registered} and done\n`;
    // The stream has already emitted text, as a long-running item has.
    const read = await stream(["Starting.\n", ...split(line), "Next.\n"], [registered]);
    for (const copy of [read.stored, read.served, read.logged]) {
      expect(copy).not.toContain("tail-SYNTH-9f3k");
      expect(copy).not.toContain("registered tail");
    }
    expect(read.stored).toBe("Starting.\npassword=***REDACTED*** and done\nNext.\n");
  }, 60_000);

  // A drop that stopped where a known value could go on holds the following text only while it matches the value; text
  // that differs streams as usual.
  it("keeps the text after a dropped value that only began like a registered value", async () => {
    const registered = "synthetic registered tail-SYNTH-9f3k";
    const line = `password=${"x".repeat(16_400)}synthetic `;
    const read = await stream(["Starting.\n", line.slice(0, 16_000), line.slice(16_000), "done.\nNext line.\n"], [registered]);
    for (const copy of [read.stored, read.served, read.logged]) {
      // The run log writes each event as a JSON line, its line breaks escaped.
      expect(copy.replaceAll("\\n", "\n")).toContain(" done.\nNext line.\n");
      expect(copy).not.toContain("x".repeat(64));
    }
    expect(read.stored).toBe("Starting.\npassword=***REDACTED*** done.\nNext line.\n");
  }, 60_000);

  // One streamed item can carry several provider messages. A message's held last word stays in its own message: it is
  // released when the next message starts, as that message's tail, also across a tool call.
  it.each([
    ["next to each other", false],
    ["separated by a tool call", true],
  ] as const)("keeps a held word in its own message when the messages are %s", async (_case, tool) => {
    const read = await stream([
      { text: "Checked ", messageId: "msg_a" }, { text: "check_status.", messageId: "msg_a" },
      ...(tool ? [{ tool: "exec-1" }] : []),
      { text: "Moving on.", messageId: "msg_b" },
    ]);
    expect([...read.messages]).toEqual([["msg_a", "Checked check_status."], ["msg_b", "Moving on."]]);
    // The tail names its message's channel as the deltas did (on the update), so a reader keeps it in the same message.
    expect(read.tails).toEqual([expect.objectContaining({ payload: expect.objectContaining({ channel: "unknown", providerItemId: "msg_a",
      update: { kind: "agentMessage", channel: "progress", providerItemId: "msg_a" } }) })]);
    expect(read.valid).toBe(true);
  }, 60_000);

  // The held end lives in the port's memory until it settles. It is also stored with the event, encrypted, so a new port
  // (a controller restart) restores it and settles it once: on an interrupted turn, and when the runner delivers its last
  // event again to the new port.
  it.each([
    ["the turn is then interrupted", false, false],
    ["the runner delivers the last event again, then the turn is interrupted", true, false],
    // The last stored event before the restart is a tool call: it carries the held output as it stands.
    ["a tool call started before it, then the turn is interrupted", false, true],
  ] as const)("keeps a held word across a controller restart when %s", async (_case, redeliverLast, tool) => {
    const read = await stream(["Checked check_status.", ...(tool ? [{ tool: "exec-1" }] : []), { restart: true, redeliverLast }], [],
      "interrupted");
    for (const copy of [read.stored, read.replayed, read.served]) expect(copy).toBe("Checked check_status.");
    expect(read.logged.match(/check_status/g)).toHaveLength(1);
    // At rest the held word is only in its encrypted form, and served copies never carry that form.
    const delta = read.rows.find(row => row.eventType === "item.delta")!;
    expect(JSON.stringify(delta.payload)).not.toContain("check_status");
    expect(delta.payload).toHaveProperty("paperclipHeldOutput.scheme", "local_encrypted_v1");
    expect(JSON.stringify(redactEventPayload(delta.payload as Record<string, unknown>))).not.toContain("paperclipHeldOutput");
    // Its source digest (which tells a repeated delivery from a changed one) is stored, and never served.
    expect(typeof (delta.payload as Record<string, unknown>).paperclipSourceDigest).toBe("string");
    expect(JSON.stringify(redactEventPayload(delta.payload as Record<string, unknown>))).not.toContain("paperclipSourceDigest");
  }, 60_000);

  // A turn interrupted with a held word stores it as the event's tail. After a restart, a recovery that re-appends that
  // stored event (as the replay returns it, tail included) is the same event: accepted, and the word is not doubled.
  it("accepts a stored terminal event appended again by a recovery after a restart", async () => {
    const read = await stream(["Checked check_status.", { interrupt: true }, { restart: true, redeliverLast: "stored" }], [], "none");
    expect(read.tails).toHaveLength(1);
    for (const copy of [read.stored, read.replayed, read.served]) expect(copy).toBe("Checked check_status.");
  }, 60_000);

  // After a restart, an event delivered again under the same id and sequence with other text is a conflict, as it is
  // without a restart; the stored row is not taken for it. The same delivery repeated succeeds (above).
  it("refuses a changed event delivered again after a controller restart", async () => {
    await expect(stream(["Checked check_status.", { restart: true, redeliverLast: "changed" }], [], "interrupted"))
      .rejects.toThrow("native_event_source_payload_conflict");
  }, 60_000);

  // The server's held end comes from text it received before the runner's own held end of the same item.
  it("puts the server's held end before the runner's own tail", async () => {
    const read = await stream(["Checked the config_value"], [], "item", [], " and the runner's end");
    expect(read.stored).toBe("Checked the config_value and the runner's end");
  }, 60_000);

  // A short secret inside a long minified JSON line (one run of non-space characters) is held from its name.
  it("masks a short secret split inside a long minified JSON line", async () => {
    const json = `{${Array.from({ length: 60 }, (_, index) => `"field${index}":"value${index}"`).join(",")},"password":"hunterSYNTH2",`
      + `${Array.from({ length: 30 }, (_, index) => `"x${index}":${index}`).join(",")}}\n`;
    expect(json.length).toBeGreaterThan(1_000);
    const read = await stream(splitAt(json, json.indexOf("hunter") + 3));
    for (const copy of [read.stored, read.served, read.logged]) {
      expect(copy).not.toContain("hun");
      expect(copy).not.toContain("terSYNTH2");
    }
    expect(read.stored).toBe(redactSensitiveText(json));
  }, 60_000);

  // A stream stopped inside a quoted value of a sensitive name: the maskers need the closing quote, so the cut value
  // is masked at release.
  it.each([
    ["item", "Setting password=\"abcSYNTH12345"],
    ["interrupted", "Setting api_key='abcSYNTH12345"],
    ["cancelled", 'Config {"password": "abcSYNTH12345'],
  ] as const)("masks a cut-off quoted value when the %s ends", async (end, text) => {
    const read = await stream([text.slice(0, -6), text.slice(-6)], [], end);
    for (const copy of [read.stored, read.served, read.logged]) expect(copy).not.toContain("abcSYNTH");
    expect(read.stored.endsWith("***REDACTED***")).toBe(true);
  }, 60_000);

  // A hold never starts inside a known value: a sensitive name inside a registered connection string, or a held last
  // word of a protected text, would leave the rest of the value held raw and no longer matched whole.
  it("masks a registered connection string whose inner name would start a hold", async () => {
    const registered = "DefaultEndpointsProtocol=https;AccountName=synthacct;AccountKey=SYNTHa1B2c3D4e5F6g7H8i9J0kLmNoPqRsTuVwXyZ==;EndpointSuffix=core.windows.net";
    const read = await stream([`Using ${registered} for`, " the blob store\n"], [registered]);
    for (const copy of [read.stored, read.served, read.logged]) {
      expect(copy).not.toContain("SYNTHa1B2c3D4e5F6g7H8i9J0k");
      expect(copy).not.toContain("EndpointSuffix");
    }
    expect(read.stored).toBe("Using ***REDACTED*** for the blob store\n");
  }, 60_000);

  it("masks a protected text whose last word would be held", async () => {
    const finding = "Reviewer finding: rotate the vault_key";
    const read = await stream([`Noted. ${finding}`, " before release\n"], [], "item", [finding]);
    for (const copy of [read.stored, read.served, read.logged]) expect(copy).not.toContain("vault_key");
    expect(read.stored).toBe("Noted. ***REDACTED*** before release\n");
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

  it("streams ordinary output unchanged when joined, including a word split at the item's end", async () => {
    const chunks = ["Building the pro", "ject now.\nAll 12 checks pass", "ed; see https://example.test/runs/42 for de", "tails and a long-wor", "d-at-the-end"];
    const read = await stream(chunks);
    expect(read.stored).toBe(chunks.join(""));
  }, 60_000);

  // A running tool call's output is not stored: providers send it as all of it so far or as the newest piece, and keep
  // its start or its end when they cut it, and the event does not say which. Its end, with all of its output, is
  // masked as one text and kept whole.
  const logged = (event: PrpEvent) => redactCanonicalNativeRunLogChunk(formatNativeRunLogEvent(event),
    { redactIdentity: <T>(value: T) => value, currentUser: { enabled: false } });
  const toolEvents = (read: Awaited<ReturnType<typeof stream>>) => read.rows.filter(row => row.eventType.startsWith("tool.execution."))
    .map(row => (row.payload as { prpEvent: PrpEvent }).prpEvent);
  /** Every copy a reader gets of the tool call's events: stored, served and logged. */
  const copies = (events: PrpEvent[]) => [
    ...events.map(event => JSON.stringify(event.payload)),
    ...events.map(event => JSON.stringify(redactEventPayload({ prpEvent: event } as unknown as Record<string, unknown>))),
    ...events.map(logged),
  ];
  const expectNoPiece = (texts: string[], secrets: string[]) => {
    for (const secret of secrets) for (const text of texts) {
      for (let at = 0; at + 6 <= secret.length; at++) expect(text).not.toContain(secret.slice(at, at + 6));
    }
  };
  /** The tool call's end as stored, replayed and logged: its output each time. */
  const completedOutput = (read: Awaited<ReturnType<typeof stream>>) => {
    const end = toolEvents(read).find(event => event.eventType === "tool.execution.completed")!;
    expect(validatePrpEvent(end).ok).toBe(true);
    expect(read.replayedEvents).toContain(end.sourceEventId);
    const output = String(end.payload.output);
    expect(logged(end)).toContain(JSON.stringify(output).slice(1, -1));
    return output;
  };

  const TOOL_VALUE = `SYNTH${"Q7w2E9r4T1y6U3i8O5p0A7s2D9f4G1h6J3"}`; // 40 characters, registered
  const TOOL_ASSIGNED = "SYNTHk9QwE2rT7yU4iO1";
  const TOOL_BEARER = `eyJhbGciOiJIUzI1NiJ9.${"eyJzdWIiOiJTWU5USCJ9"}.SYNTHsig4Kq9Wm2Xv7Zb3Nc8`;
  const toolText = `${TOOL_VALUE}\nexport API_TOKEN="${TOOL_ASSIGNED}"\nAuthorization: Bearer ${TOOL_BEARER}\ndone\n`;
  it.each([
    ["all of the output so far, one character more each time", (text: string) => Array.from({ length: text.length }, (_, index) => text.slice(0, index + 1))],
    ["the newest 3 characters each time", (text: string) => Array.from({ length: Math.ceil(text.length / 3) }, (_, index) => text.slice(index * 3, index * 3 + 3))],
  ] as const)("stores a running tool call's output sent as %s only at its end, masked", async (_case, progress) => {
    const read = await stream([
      ...progress(toolText).map(toolOutput => ({ toolOutput, execution: "exec-slow" })),
      { toolOutput: toolText, execution: "exec-slow", done: true },
    ], [TOOL_VALUE]);
    const events = toolEvents(read);
    expect(events).toHaveLength(progress(toolText).length + 1);
    for (const event of events.slice(0, -1)) {
      expect(event.payload.output).toBeNull();
      expect(event.payload.progress).toBe(TOOL_PROGRESS_OUTPUT_WITHHELD);
    }
    expectNoPiece(copies(events), [TOOL_VALUE, TOOL_ASSIGNED, TOOL_BEARER]);
    const output = completedOutput(read);
    expect(output).toContain("export API_TOKEN=");
    expect(output).toMatch(/\ndone\n$/);
  }, 120_000);

  // Output the provider kept whole is stored whole: a result cut to its start (4,096 bytes and a marker), a single-line
  // JSON result cut to its end, and repeated lines.
  const startKept = `${"x".repeat(4_096)}…[truncated]`;
  const endKept = `${'"field":"value",'.repeat(300)}"last":1}`;
  const repeated = "step ok\n".repeat(40);
  it.each([
    ["a 5,000-byte single-line result cut to its start", startKept, true],
    ["a single-line JSON result cut to its end", endKept, true],
    ["repeated lines", repeated, false],
  ] as const)("keeps %s exactly at the tool call's end", async (_case, output, truncated) => {
    const read = await stream([
      { toolOutput: output.slice(0, 100), execution: "exec-keep" },
      { toolOutput: output, execution: "exec-keep", done: true, truncated },
    ], [TOOL_VALUE]);
    expect(completedOutput(read)).toBe(output);
  }, 60_000);

  // A first progress event with no output, then all of the output so far, a restart in the middle of the tool call,
  // and repeated lines around a registered value: nothing of it before the end, the end masked.
  it("withholds a running tool call's output across a restart, from an empty first output", async () => {
    const text = `step ok\nstep ok\n${TOOL_VALUE}\nstep ok\n`;
    const read = await stream([
      { toolOutput: "", execution: "exec-r" },
      { toolOutput: text.slice(0, 20), execution: "exec-r" },
      { restart: true },
      { toolOutput: text.slice(0, 40), execution: "exec-r" },
      { toolOutput: text, execution: "exec-r" },
      { toolOutput: text, execution: "exec-r", done: true },
    ], [TOOL_VALUE], "none");
    expectNoPiece(copies(toolEvents(read)), [TOOL_VALUE]);
    expect(completedOutput(read)).toBe("step ok\nstep ok\n***REDACTED***\nstep ok\n");
  }, 60_000);

  // An output cut to its end can start inside a registered value: the value's rest is masked at the end's start.
  it("masks a registered value's rest at the start of a tool call's output cut to its end", async () => {
    const value = "alpha bravocharlie";
    const read = await stream([{ toolOutput: `${value.slice(6)}\nnext\n`, execution: "exec-cut", done: true, truncated: true }], [value]);
    const output = completedOutput(read);
    expect(output).not.toContain("bravocharlie");
    expect(output).toMatch(/\nnext\n$/);
  }, 60_000);

  // A tool call's whole output at the limit, its assignment masked to the longer marker: the stored event stays within
  // the event's limit (marked cut), so a replay and the run log keep it.
  it("keeps a masked tool call's end within the event's output limit", async () => {
    const head = 'export API_TOKEN="aB3dE6fG"\n';
    const output = head + "line of ordinary output\n".repeat(Math.ceil((65_536 - head.length) / 24)).slice(0, 65_536 - head.length);
    expect(output.length).toBe(65_536);
    const read = await stream([{ toolOutput: output, execution: "exec-big", done: true }], [], "item");
    const stored = completedOutput(read);
    expect(stored.length).toBeLessThanOrEqual(65_536);
    expect(stored).not.toContain("aB3dE6fG");
    expect(toolEvents(read).at(-1)!.payload.outputTruncated).toBe(true);
  }, 60_000);

  // After a restart, a re-delivery under the same id and sequence must be shown to be the same event as sent.
  it.each([
    ["a progress row stored before source digests", [{ toolOutput: "export API_TOKEN=\"aaaaaaaaaa\"\nnext\n", execution: "exec-1" },
      { restart: true, redeliverLast: "changed", legacy: true }]],
    ["a tool call's end whose changed output masks to the same text", [{ toolOutput: "export API_TOKEN=\"aaaaaaaaaa\"\nnext\n", execution: "exec-1", done: true },
      { restart: true, redeliverLast: "changed" }]],
  ] as const)("refuses a changed re-delivery after a restart for %s", async (_case, chunks) => {
    await expect(stream([...chunks] as Chunk[], [], "none")).rejects.toThrow("native_event_source_payload_conflict");
  }, 60_000);

  // Progress text is built from the output, a title, a status or the input, so none of it is stored while the tool
  // runs: here from each provider's own normalizer (the Rust runner's shape: its update's text).
  const piece = TOOL_VALUE.slice(0, 24);
  const progressEvents = (): Array<[string, { eventType: string; payload: Record<string, unknown> }]> => {
    const only = (events: Array<{ eventType: string; payload: Record<string, unknown> }>) =>
      events.find(event => event.eventType === "tool.execution.progressed")!;
    return [
      ["Codex", only(canonicalProviderEventsFromCodex("item/commandExecution/outputDelta",
        { itemId: "exec-codex", delta: `printing ${piece}` }) as never)],
      ["OpenCode", only(canonicalProviderEventsFromOpenCodePart({ type: "tool", id: "part-1", callID: "exec-oc", tool: "bash",
        state: { status: "running", title: `printing ${piece}`, output: "step ok\n" } }) as never)],
      ["ACP", only(canonicalProviderEventsFromAcpxRuntimeEvent({ type: "tool_call", tag: "tool_call_update", toolCallId: "exec-acp",
        title: "Terminal", status: "in_progress", text: `printing ${piece}`, rawOutput: "step ok\n" }, "acp-item") as never)],
      ["the Rust runner", { eventType: "tool.execution.progressed", payload: { schema: "paperclip.tool.execution.v1",
        executionId: "exec-rust", transport: "builtin", operation: "execute", name: "Terminal", status: "running", progress: `printing ${piece}`,
        output: "", outputBytes: 0, outputTruncated: false, outputDigest: null } }],
    ];
  };
  it.each(progressEvents())("stores no progress text of a running tool call from %s", async (_case, provider) => {
    expect(provider?.eventType).toBe("tool.execution.progressed");
    expect(JSON.stringify(provider.payload)).toContain(piece);
    const read = await stream([{ provider }], [TOOL_VALUE], "none");
    const [stored] = toolEvents(read);
    expect(stored!.payload.progress).toBe(TOOL_PROGRESS_OUTPUT_WITHHELD);
    expect(stored!.payload.output).toBeNull();
    expectNoPiece(copies(toolEvents(read)), [TOOL_VALUE]);
  }, 60_000);

  // With the agent's managed identity, ordinary output that starts like the end of its key's PEM text is kept as
  // written: an uncut output, and one the runner cut keeping its start, start with their own first text.
  const identityPem = generateKeyPairSync("ed25519").privateKey.export({ type: "pkcs8", format: "pem" }).toString();
  it.each([
    ["a report heading", "---- report ----\nok\n", false],
    ["a public certificate", "-----BEGIN CERTIFICATE-----\nMIIBsynthetic\n-----END CERTIFICATE-----\n", false],
    ["a report heading cut at its end by the runner", `---- report ----\n${"ok\n".repeat(10)}…[truncated]`, true],
    ["a report heading at the start of an output cut at its start", `---- report ----\n${"ok\n".repeat(10)}`, true],
    ["a public certificate at the start of an output cut at its start", "-----BEGIN CERTIFICATE-----\nMIIBsynthetic\n", true],
  ] as const)("keeps %s unchanged at a tool call's end with a managed identity", async (_case, output, truncated) => {
    const read = await stream([{ toolOutput: output, execution: "exec-pem", done: true, truncated }], [], "none", [], undefined, identityPem);
    expect(completedOutput(read)).toBe(output);
  }, 60_000);

  // A registered value at the start of a long output, cut by two steps that keep different ends and lose the cut's
  // mark: its rest at the start of what is kept is masked, whatever the mark says.
  const cutValue = "alpha bravocharlie";
  const longOutput = `${cutValue}\n${"line of ordinary output\n".repeat(2_800)}`.slice(0, 65_542);
  /** The Rust runner's `bounded_output` (runner-core): the first 4,096 bytes and its mark, marked cut. Built here. */
  const rustBounded = (executionId: string, transport: string, output: string) => ({ eventType: "tool.execution.completed",
    payload: { schema: "paperclip.tool.execution.v1", executionId, transport, operation: "execute", name: "Terminal",
      status: "completed", output: output.length > 4_096 ? `${output.slice(0, 4_096)}…[truncated]` : output,
      outputBytes: Buffer.byteLength(output), outputTruncated: output.length > 4_096, outputDigest: null } });
  const composed = (): Array<[string, { eventType: string; payload: Record<string, unknown> }]> => {
    // OpenCode keeps the end (64 KiB); its proxy forwards the first 16 KiB of that to the Rust runner as an item, which
    // keeps the first 4,096 bytes (the normalizer and the proxy are the real ones; the runner's step is built here).
    const opencode = (canonicalProviderEventsFromOpenCodePart({ type: "tool", id: "part-2", callID: "exec-oc2", tool: "bash",
      state: { status: "completed", output: longOutput } }) as Array<{ eventType: string; payload: Record<string, unknown> }>)
      .find(event => event.eventType === "tool.execution.completed")!;
    const notification = openCodeProxyToolNotification({ eventType: "tool.execution.completed", threadId: "thread-1", turnId: "turn-1",
      payload: opencode.payload })!;
    const item = notification.params.item as { output: string };
    // The ACP sidecar keeps the end (64 KiB); the Rust runner keeps the first 4,096 bytes of that (both built here).
    return [["OpenCode through its proxy and the Rust runner", rustBounded("exec-oc2", "builtin", item.output)],
      ["ACP through the Rust runner", rustBounded("exec-acp2", "builtin", longOutput.slice(-65_536))]];
  };
  it.each(composed())("masks a registered value's rest at the start of a long output cut by %s", async (_case, provider) => {
    expect(String(provider.payload.output).startsWith("bravocharlie")).toBe(true);
    const read = await stream([{ provider }], [cutValue], "none");
    const output = completedOutput(read);
    expect(output.startsWith("***REDACTED***\nline of ordinary output\n")).toBe(true);
    for (const copy of copies(toolEvents(read))) expect(copy).not.toContain("bravocharlie");
  }, 60_000);

  // A sensitive line past the hold's bound (the output's last line, with no line break): its value is dropped, and the
  // ordinary text after it is kept as written, also when it looks like the end of a registered value.
  it("keeps the text after a sensitive value on a long line at a tool call's end exactly", async () => {
    const rest = ` done ${"x".repeat(17_000)}`;
    const read = await stream([{ toolOutput: `API_TOKEN=xyz${rest}`, execution: "exec-long", done: true }], ["alpha done"], "none");
    expect(completedOutput(read)).toBe(`API_TOKEN=***REDACTED***${rest}`);
  }, 60_000);

  // Every rest of 6 or more characters of a registered value at the start of an output that may have been cut is
  // masked: all 12 of `alpha bravocharlie`'s.
  it.each(Array.from({ length: cutValue.length - 6 }, (_, index) => cutValue.length - 1 - index))(
    "masks a registered value's last %i characters at the start of a cut output", async (size) => {
      const read = await stream([{ toolOutput: `${cutValue.slice(-size)}\nnext line\n`, execution: `exec-rest-${size}`, done: true,
        truncated: true }], [cutValue], "none");
      expect(completedOutput(read)).toBe("***REDACTED***\nnext line\n");
    }, 60_000);

  // A registered database URL ending `/postgres`, and an image listing that starts with `postgres:`: uncut, it is kept as
  // written; cut, only the value's rest is masked and the text after it is kept.
  const databaseUrl = "postgresql://synth:SYNTHpw7@db.example:5432/postgres";
  it.each([
    ["an uncut", false, "postgres:17-alpine\n"],
    ["a marked-cut", true, "***REDACTED***:17-alpine\n"],
  ] as const)("keeps the text after a value's rest at the start of %s output", async (_case, truncated, expected) => {
    const read = await stream([{ toolOutput: "postgres:17-alpine\n", execution: "exec-db", done: true, truncated }], [databaseUrl], "none");
    expect(completedOutput(read)).toBe(expected);
  }, 60_000);
});
