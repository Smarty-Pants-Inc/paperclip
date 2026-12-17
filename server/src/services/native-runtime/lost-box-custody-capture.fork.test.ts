// test-budget:allow-standalone-db: fork-only real-filesystem cases (no database) kept out of the upstream session suites so upstream syncs merge cleanly
import { createHash, randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { appendFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { advanceLostBoxAttempt, captureLostBoxCustody, createLostBoxEventSink, lostBoxAttemptStates, recordLostBoxEmptyDisposition, lostBoxPiSessionStillHasPrefix, piSessionHeaderVersion, type CustodyCommandRunner } from "./lost-box-custody-capture.js";
import { verifyLostBoxCustody } from "./lost-box-custody.js";
import { REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT } from "./native-session-executor.js";

/** A real shell on the real filesystem stands for the box: the commands the capture sends run for real against a temporary directory. No mock of any command. */
const dirs: string[] = [];
const temp = () => { const dir = mkdtempSync(join(tmpdir(), "lost-box-capture-")); dirs.push(dir); return dir; };
afterEach(() => { for (const dir of dirs.splice(0)) { try { execFileSync("chmod", ["-R", "u+w", dir]); } catch { /* best effort */ } rmSync(dir, { recursive: true, force: true }); } });
import { execFileSync } from "node:child_process";

const shellRunner: CustodyCommandRunner = {
  execute: request => new Promise(resolve => execFile(request.command, request.args, { maxBuffer: 256 * 1024 * 1024 }, (error, stdout, stderr) =>
    resolve({ exitCode: error ? (typeof (error as { code?: unknown }).code === "number" ? (error as { code: number }).code : 1) : 0, timedOut: false, stdout, stderr }))),
};

function box(version: number | "none" = 3) {
  const sessionId = randomUUID(), sessionRoot = temp(), root = temp();
  const state = join(sessionRoot, "sessions", "hash", "runner");
  const sessionHash = createHash("sha256").update(sessionId).digest("hex");
  mkdirSync(join(state, "pi-sessions", sessionHash), { recursive: true });
  writeFileSync(join(state, "runner-state.json"), '{"lifecycle":"ready","outbox":[{"eventType":"runner.reconciled"}]}');
  writeFileSync(join(state, "codex-provider-state.json"), '{"lifecycle":"turn_active"}');
  const pi = join(state, "pi-sessions", sessionHash, "session.jsonl");
  if (version !== "none") writeFileSync(pi, `${JSON.stringify({ type: "session", version, id: "abc" })}\n${JSON.stringify({ type: "message", text: "hello" })}\n{"type":"message","te`);
  mkdirSync(join(state, "process-lineage"), { recursive: true });
  writeFileSync(join(state, "process-lineage", "lineage-1-0.json"), '{"pid":1}');
  writeFileSync(join(state, "process-lineage", "writer-1.json"), '{"writer":1}');
  writeFileSync(join(state, "runner-process.identity"), "nonce\n123\n");
  mkdirSync(join(root, "control-plane"), { recursive: true });
  writeFileSync(join(root, "control-plane", "control-plane-state.json"), '{"commands":[]}');
  writeFileSync(join(root, "warm.json"), '{"warm":true}');
  const capture = (ownerRunId = randomUUID(), expectedProviderSessionId = "abc") => captureLostBoxCustody({ runner: shellRunner, remoteStateDirectory: state, root, ownerRunId, normalizedSessionId: sessionId, expectedProviderSessionId, providerStateFilename: "codex-provider-state.json",
    localFiles: [{ name: "warm-checkpoint.json", path: join(root, "warm.json") }, { name: "absent.json", path: join(root, "does-not-exist.json") }],
    inlineFiles: [{ name: "controller-checkpoint-rows.json", bytes: Buffer.from('[{"part":"header"}]'), source: "native_runner_checkpoints" }] });
  return { state, root, pi, capture, sessionRoot };
}

describe("the lost-box custody capture from the box", () => {
  it("copies the raw files and the Pi session byte for byte, records the hashes, and the copy verifies", async () => {
    const b = box();
    const owner = randomUUID();
    const { directory, piSession } = await b.capture(owner);
    expect(verifyLostBoxCustody(directory)).toMatchObject({ ok: true });
    expect(readFileSync(join(directory, "runner-state.json"), "utf8")).toContain("runner.reconciled");
    expect(readFileSync(join(directory, "codex-provider-state.json"), "utf8")).toContain("turn_active");
    expect(readFileSync(join(directory, "control-plane-state.json"), "utf8")).toBe('{"commands":[]}');
    // What the reap removes (the dead writer's lineage and the process marker) and what a later step replaces (the warm checkpoint) are part of the original; an absent optional file is skipped.
    expect(readFileSync(join(directory, "lineage-lineage-1-0.json"), "utf8")).toBe('{"pid":1}');
    expect(readFileSync(join(directory, "lineage-writer-1.json"), "utf8")).toBe('{"writer":1}');
    expect(readFileSync(join(directory, "runner-process.identity"), "utf8")).toBe("nonce\n123\n");
    expect(readFileSync(join(directory, "warm-checkpoint.json"), "utf8")).toBe('{"warm":true}');
    expect(existsSync(join(directory, "absent.json"))).toBe(false);
    expect(readFileSync(join(directory, "controller-checkpoint-rows.json"), "utf8")).toBe('[{"part":"header"}]');
    const live = readFileSync(b.pi);
    expect(piSession.sha256).toBe(createHash("sha256").update(live).digest("hex"));
    expect(piSession.size).toBe(live.length);
    // The on-box copy is read-only and identical; the live file was not touched.
    expect(readFileSync(piSession.copyPath).equals(live)).toBe(true);
    expect(statSync(piSession.copyPath).mode & 0o777).toBe(0o400);
    expect(JSON.parse(readFileSync(join(directory, "pi-session.sha256.json"), "utf8"))).toMatchObject({ sha256: piSession.sha256, size: live.length });
    // The whole Pi file is in the custody directory too (and verified with it).
    expect(readFileSync(join(directory, "pi-session.jsonl")).equals(live)).toBe(true);
  });

  it("refuses a Pi session file whose header is another session's, before anything is kept or recorded", async () => {
    const b = box();
    const owner = randomUUID();
    await expect(b.capture(owner, "the-owners-session")).rejects.toThrow("lost_box_custody_pi_session_not_the_owners");
    expect(existsSync(join(b.root, "lost-box-custody"))).toBe(false);
    expect(lostBoxAttemptStates(b.root, owner)).toEqual([]);
    await expect(b.capture(owner, "")).rejects.toThrow("lost_box_custody_pi_session_not_the_owners");
  });
  it("refuses when the process marker cannot be read: nothing is kept and no attempt is recorded", async () => {
    const b = box();
    rmSync(join(b.state, "runner-process.identity"));
    const owner = randomUUID();
    await expect(b.capture(owner)).rejects.toThrow("lost_box_custody_process_marker_unreadable");
    expect(lostBoxAttemptStates(b.root, owner)).toEqual([]);
  });

  it("proves after a settle that the recorded bytes are still a prefix of the live file (append-only), and notices a rewrite", async () => {
    const b = box();
    const { piSession } = await b.capture();
    appendFileSync(b.pi, '\n{"type":"message","text":"appended by the settle"}\n');
    expect(await lostBoxPiSessionStillHasPrefix(shellRunner, piSession)).toBe(true);
    writeFileSync(b.pi, "rewritten from the top\n");
    expect(await lostBoxPiSessionStillHasPrefix(shellRunner, piSession)).toBe(false);
  });

  it.each([1, 2, 4])("refuses a Pi session whose header is version %i (Pi would rewrite it whole on resume)", async version => {
    const b = box(version);
    await expect(b.capture()).rejects.toThrow("lost_box_custody_pi_session_header_unsupported");
    expect(existsSync(join(b.root, "lost-box-custody"))).toBe(false);
  });

  it("downloads a Pi session larger than one slice whole and hash-checked", async () => {
    const b = box();
    const big = Buffer.concat([Buffer.from(`${JSON.stringify({ type: "session", version: 3, id: "big" })}\n`), Buffer.alloc(2_500_000, "x")]);
    writeFileSync(b.pi, big);
    const { directory, piSession } = await b.capture(undefined, "big");
    expect(readFileSync(join(directory, "pi-session.jsonl")).equals(big)).toBe(true);
    expect(piSession.size).toBe(big.length);
    expect(verifyLostBoxCustody(directory)).toMatchObject({ ok: true });
  });

  it("refuses a box with no Pi session file, and writes nothing", async () => {
    const b = box("none");
    await expect(b.capture()).rejects.toThrow("lost_box_custody_pi_session_unreadable");
    expect(existsSync(join(b.root, "lost-box-custody"))).toBe(false);
  });

  it("allows one capture per owner: a second attempt is refused and the first copy stays", async () => {
    const b = box(), owner = randomUUID();
    const first = await b.capture(owner);
    await expect(b.capture(owner)).rejects.toThrow("lost_box_custody_attempt_already_made");
    // The one-try marker is its own file beside the copy, not part of the verified copy.
    expect(readdirSync(join(b.root, "lost-box-custody")).sort()).toEqual([`${owner}.attempt`, first.directory.split("/").pop()!].sort());
    expect(verifyLostBoxCustody(first.directory)).toMatchObject({ ok: true });
  });

  it("reads the Pi session header version only from a session header line", () => {
    expect(piSessionHeaderVersion(Buffer.from('{"type":"session","version":3}\nrest'))).toBe(3);
    expect(piSessionHeaderVersion(Buffer.from('{"type":"message","version":3}\n'))).toBeNull();
    expect(piSessionHeaderVersion(Buffer.from("not json\n"))).toBeNull();
    expect(piSessionHeaderVersion(Buffer.from('{"type":"session","version":3}'))).toBeNull();
  });
});

describe("the lost-box event sink: the one place that decides what the settle may emit", () => {
  const owner = "run-owner";
  // The Runner's wire frame around an event: protocol, version, kind and the six identity fields, the event as its payload.
  const frameOf = (e: { runId: string; normalizedSessionId?: string }) => ({ protocol: "paperclip.prp", version: 1, kind: "event", runnerInstanceId: "runner-1", environmentLeaseId: "lease-1", runId: e.runId,
    normalizedSessionId: e.normalizedSessionId ?? "s", turnId: "t", itemId: "i", payload: e }) as Record<string, unknown>;
  const framed = (options: Omit<Parameters<typeof createLostBoxEventSink>[0], "vanishedTurnId"> & { vanishedTurnId?: () => string | undefined }) => { const raw = createLostBoxEventSink({ vanishedTurnId: () => "turn-1", ...options }); return (e: never, envelope: Record<string, unknown> | null = frameOf(e)) => raw(e, envelope ?? undefined); };
  const event = (eventType: string, sourceEventId: string, runId = owner) => ({ eventType, sourceEventId, sourceSeq: 1, sourceInstanceId: "runner-1", runId, normalizedSessionId: "s", payload: {} }) as never;
  const failed = (sourceEventId: string, providerTurnId = "turn-1") => ({ ...(event("turn.failed", sourceEventId) as object), payload: { providerTurnId } }) as never;
  const proposed = (sourceEventId: string) => ({ ...(event("run.result.proposed", sourceEventId) as object), payload: fallbackResult }) as never;
  const ended = (sourceEventId: string) => ({ ...(event("run.terminal", sourceEventId) as object), payload: fallbackTerminal }) as never;
  const file = () => join(temp(), "events.jsonl");
  const fallbackResult = { runnerFallback: true, completionClaim: { objectiveSatisfied: false }, reportedWorkDisposition: "needs_review" };
  const fallbackTerminal = { runTerminalState: "failed", turnTerminalState: "failed", reportedWorkDisposition: "needs_review" };
  it("records the Runner's own fallback closure of the vanished turn (result proposal that claims nothing, failed terminal) whole", async () => {
    const path = file();
    const sink = framed({ file: path, ownerRunId: owner });
    await sink(proposed("a:8"));
    await sink(failed("a:9"));
    await sink(ended("a:10"));
    expect(readFileSync(path, "utf8").trim().split("\n")).toHaveLength(3);
  });
  it("records a closure without a completion contract (the turn's failure alone), and keeps maintenance events between other events", async () => {
    const path = file();
    const sink = framed({ file: path, ownerRunId: owner });
    await sink(event("session.reconciled", "a:7"));
    await sink(failed("a:9"));
    expect(readFileSync(path, "utf8").trim().split("\n")).toHaveLength(2);
  });
  // The tail is the vanished turn's, in the Runner's own order: proposal, failure, terminal; judged against what was kept before it (so also after a restart).
  it.each([
    ["a turn failure that names another turn", async (sink: ReturnType<typeof framed>) => { await sink(failed("a:9", "turn-2")); }],
    ["a turn failure with no turn named", async (sink: ReturnType<typeof framed>) => { await sink({ ...(failed("a:9") as object), payload: {} } as never); }],
    ["a second turn failure", async (sink: ReturnType<typeof framed>) => { await sink(failed("a:9")); await sink(failed("a:11")); }],
    ["a result proposal after the turn failure", async (sink: ReturnType<typeof framed>) => { await sink(failed("a:9")); await sink(proposed("a:8")); }],
    ["a second result proposal", async (sink: ReturnType<typeof framed>) => { await sink(proposed("a:8")); await sink(proposed("a:12")); }],
    ["a turn failure with another event between it and its proposal", async (sink: ReturnType<typeof framed>) => { await sink(proposed("a:8")); await sink(event("harness.diagnostic", "a:13")); await sink(failed("a:9")); }],
    ["a terminal with no turn failure before it", async (sink: ReturnType<typeof framed>) => { await sink(proposed("a:8")); await sink(ended("a:10")); }],
    ["a terminal with no proposal before the failure", async (sink: ReturnType<typeof framed>) => { await sink(failed("a:9")); await sink(ended("a:10")); }],
    ["a second terminal", async (sink: ReturnType<typeof framed>) => { await sink(proposed("a:8")); await sink(failed("a:9")); await sink(ended("a:10")); await sink(ended("a:14")); }],
  ])("refuses %s", async (_name, run) => {
    const path = file();
    await expect(run(framed({ file: path, ownerRunId: owner }))).rejects.toThrow("lost_box_settle_unexpected_event");
  });
  // A HELD RESULT: the Runner's own recovered tail has no turn failure and no fallback proposal; its terminal says the turn completed and succeeded (the filed result is in the journal).
  describe("a held result's recovered terminal", () => {
    const heldOpts = (over: Record<string, unknown> = {}) => ({ heldResult: () => ({ proposalDisposition: "done" }), ...over });
    const reconciled = (id: string, previous = "turn-1", active: string | null = null) => ({ ...(event("session.reconciled", id) as object), payload: { previousProviderTurnId: previous, activeProviderTurnId: active, provider: "pi_rpc" } }) as never;
    const terminal = (id: string, over: Record<string, unknown> = {}) => ({ ...(event("run.terminal", id) as object), payload: { provider: "pi_rpc", reportedWorkDisposition: "done", runTerminalState: "succeeded", turnTerminalState: "completed",
      schema: "paperclip.prp.terminal.v1", ...over } }) as never;
    const tail = async (sink: ReturnType<typeof framed>) => {
      await sink(event("runner.reconciled", "h:1")); await sink(event("harness.diagnostic", "h:2")); await sink(event("harness.diagnostic", "h:3")); await sink(event("session.resumed", "h:4")); await sink(reconciled("h:5"));
    };
    it("is kept whole, after the Runner reconciled the vanished turn, and only once", async () => {
      const path = file();
      const sink = framed({ file: path, ownerRunId: owner, ...heldOpts() });
      await tail(sink);
      await sink(terminal("h:6"));
      expect(readFileSync(path, "utf8").trim().split("\n")).toHaveLength(6);
      await sink(terminal("h:6"));
      expect(readFileSync(path, "utf8").trim().split("\n")).toHaveLength(6);
      await expect(sink(terminal("h:7"))).rejects.toThrow("lost_box_settle_unexpected_event");
    });
    it.each([
      ["no held-result mode", {}, async (sink: ReturnType<typeof framed>) => { await tail(sink); await sink(terminal("h:6")); }],
      ["a terminal whose previous event is not the reconciliation", heldOpts(), async (sink: ReturnType<typeof framed>) => { await tail(sink); await sink(event("harness.diagnostic", "h:8")); await sink(terminal("h:6")); }],
      ["a terminal with no reconciliation before it", heldOpts(), async (sink: ReturnType<typeof framed>) => { await sink(event("runner.reconciled", "h:1")); await sink(terminal("h:6")); }],
      ["a reconciliation of another turn", heldOpts(), async (sink: ReturnType<typeof framed>) => { await sink(reconciled("h:5", "turn-2")); await sink(terminal("h:6")); }],
      ["a reconciliation that left a turn active", heldOpts(), async (sink: ReturnType<typeof framed>) => { await sink(reconciled("h:5", "turn-1", "turn-3")); await sink(terminal("h:6")); }],
      ["another disposition than the filed proposal's", heldOpts(), async (sink: ReturnType<typeof framed>) => { await tail(sink); await sink(terminal("h:6", { reportedWorkDisposition: "needs_review" })); }],
      ["a terminal that is not succeeded", heldOpts(), async (sink: ReturnType<typeof framed>) => { await tail(sink); await sink(terminal("h:6", { runTerminalState: "failed" })); }],
      ["a turn that did not complete", heldOpts(), async (sink: ReturnType<typeof framed>) => { await tail(sink); await sink(terminal("h:6", { turnTerminalState: "failed" })); }],
      ["a turn failure in held-result mode", heldOpts(), async (sink: ReturnType<typeof framed>) => { await sink(failed("h:9")); }],
      ["a fallback proposal in held-result mode", heldOpts(), async (sink: ReturnType<typeof framed>) => { await sink(proposed("h:8")); }],
    ] as Array<[string, Record<string, unknown>, (sink: ReturnType<typeof framed>) => Promise<void>]>)("refuses %s", async (_name, opts, run) => {
      await expect(run(framed({ file: file(), ownerRunId: owner, ...opts }))).rejects.toThrow("lost_box_settle_unexpected_event");
    });
  });
  it("refuses the whole closure when no turn was left open", async () => {
    await expect(framed({ file: file(), ownerRunId: owner, vanishedTurnId: () => undefined })(failed("a:9"))).rejects.toThrow("lost_box_settle_unexpected_event");
  });
  it("judges a later event against what an earlier attempt kept: the tail continues across a restart", async () => {
    const path = file();
    await framed({ file: path, ownerRunId: owner })(proposed("a:8"));
    await framed({ file: path, ownerRunId: owner })(failed("a:9"));
    await framed({ file: path, ownerRunId: owner })(ended("a:10"));
    await expect(framed({ file: path, ownerRunId: owner })(failed("a:15"))).rejects.toThrow("lost_box_settle_unexpected_event");
  });
  it.each([
    ["a result proposal that is not the Runner's fallback (a held result)", "run.result.proposed", { ...fallbackResult, runnerFallback: undefined }],
    ["a result proposal that claims the objective satisfied", "run.result.proposed", { ...fallbackResult, completionClaim: { objectiveSatisfied: true } }],
    ["a result proposal that is not for review", "run.result.proposed", { ...fallbackResult, reportedWorkDisposition: "complete" }],
    ["a result proposal with no payload", "run.result.proposed", undefined],
    ["a terminal that is not failed", "run.terminal", { ...fallbackTerminal, runTerminalState: "completed" }],
    ["a terminal whose turn did not fail", "run.terminal", { ...fallbackTerminal, turnTerminalState: "completed" }],
    ["a terminal that is not for review", "run.terminal", { ...fallbackTerminal, reportedWorkDisposition: "complete" }],
    ["a completed turn", "turn.completed", fallbackTerminal],
  ] as Array<[string, string, unknown]>)("refuses %s", async (_name, eventType, payload) => {
    const path = file();
    await expect(framed({ file: path, ownerRunId: owner })({ ...(event(eventType, "a:10") as object), payload } as never)).rejects.toThrow("lost_box_settle_unexpected_event");
    expect(existsSync(path)).toBe(false);
  });
  it.each(["runner.reconciled", "harness.diagnostic", "session.resumed", "session.reconciled"])("records the known maintenance event %s whole, once", async eventType => {
    const path = file();
    const sink = framed({ file: path, ownerRunId: owner });
    await sink(event(eventType, "a:1"));
    await sink(event(eventType, "a:1"));
    const lines = readFileSync(path, "utf8").trim().split("\n");
    expect(lines).toHaveLength(1);
    // The whole wire frame is kept, with the event as its payload; the file is the owner's alone.
    expect(JSON.parse(lines[0]!)).toMatchObject({ sourceEventId: "a:1", envelope: { kind: "event", runId: owner, runnerInstanceId: "runner-1", environmentLeaseId: "lease-1",
      normalizedSessionId: "s", turnId: "t", itemId: "i", payload: { eventType, sourceEventId: "a:1", sourceInstanceId: "runner-1", runId: owner } } });
    expect(statSync(path).mode & 0o777).toBe(0o600);
  });
  it.each([
    ["no frame", null],
    ["a frame that is not an event frame", { ...frameOf(failed("a:11") as never), kind: "command" }],
    ["a frame of another run", { ...frameOf(failed("a:11") as never), runId: "run-other" }],
    ["a frame whose payload is another event", { ...frameOf(failed("a:11") as never), payload: failed("a:12") }],
  ] as Array<[string, Record<string, unknown> | null]>)("refuses %s and records nothing", async (_name, envelope) => {
    const path = file();
    await expect(framed({ file: path, ownerRunId: owner })(failed("a:11") as never, envelope)).rejects.toThrow("lost_box_settle_event_envelope_invalid");
    expect(existsSync(path)).toBe(false);
  });
  it("keeps a torn last line as evidence and starts the next frame on its own line, which a restart reads", async () => {
    const path = file();
    writeFileSync(path, '{"sourceEventId":"a:20","frameDigest":"torn');
    const before = readFileSync(path, "utf8");
    await framed({ file: path, ownerRunId: owner })(failed("a:21") as never);
    const text = readFileSync(path, "utf8");
    expect(text.startsWith(before + "\n")).toBe(true);
    const lines = text.trim().split("\n");
    expect(lines).toHaveLength(2);
    expect(JSON.parse(lines[1]!)).toMatchObject({ sourceEventId: "a:21" });
    // a restart: the intact frame is found (a replay is a no-op), the torn one is no id
    await framed({ file: path, ownerRunId: owner })(failed("a:21") as never);
    expect(readFileSync(path, "utf8")).toBe(text);
  });
  it("refuses the same event under a different frame as a conflict", async () => {
    const path = file(), sink = framed({ file: path, ownerRunId: owner });
    await sink(failed("a:13") as never);
    await expect(sink(failed("a:13") as never, { ...frameOf(failed("a:13") as never), turnId: "other" })).rejects.toThrow("lost_box_settle_event_conflict");
  });
  it("stays idempotent after a restart: it reads the ids already recorded", async () => {
    const path = file();
    await framed({ file: path, ownerRunId: owner })(failed("a:7"));
    await framed({ file: path, ownerRunId: owner })(failed("a:7"));
    await framed({ file: path, ownerRunId: owner })(event("session.reconciled", "a:8"));
    expect(readFileSync(path, "utf8").trim().split("\n")).toHaveLength(2);
  });
  it.each([
    ["usage.reported", "lost_box_settle_unexpected_event"],
    ["tool.result", "lost_box_settle_unexpected_event"],
    ["run.terminal", "lost_box_settle_unexpected_event"],
  ])("refuses %s rather than dropping it, and records nothing", async (eventType, message) => {
    const path = file();
    await expect(framed({ file: path, ownerRunId: owner })(event(eventType, "a:2"))).rejects.toThrow(message);
    expect(existsSync(path)).toBe(false);
  });
  it("refuses the same source id with other bytes (a conflict), and accepts the identical replay", async () => {
    const path = file(), sink = framed({ file: path, ownerRunId: owner });
    await sink(failed("a:5"));
    await sink(failed("a:5"));
    await expect(sink({ ...(failed("a:5") as object), payload: { error: "different" } } as never)).rejects.toThrow("lost_box_settle_event_conflict");
    await expect(framed({ file: path, ownerRunId: owner })({ ...(failed("a:5") as object), payload: { error: "different" } } as never)).rejects.toThrow("lost_box_settle_event_conflict");
    expect(readFileSync(path, "utf8").trim().split("\n")).toHaveLength(1);
  });
  it("refuses an event of another run and an event with no source id", async () => {
    const path = file(), sink = framed({ file: path, ownerRunId: owner });
    await expect(sink(event("turn.failed", "a:3", "run-other"))).rejects.toThrow("lost_box_settle_event_of_another_run");
    await expect(sink(event("turn.failed", ""))).rejects.toThrow("lost_box_settle_event_unidentified");
    expect(existsSync(path)).toBe(false);
  });
  it("runs the owner's accounting disposition once per new event, before recording it, and a failure there records nothing so a replay retries it", async () => {
    const path = file();
    let calls = 0, fail = true;
    const sink = framed({ file: path, ownerRunId: owner, beforeRecord: async () => { calls += 1; if (fail) throw new Error("native_recovery_usage_source_unproven"); } });
    await expect(sink(failed("a:9"))).rejects.toThrow("native_recovery_usage_source_unproven");
    expect(existsSync(path)).toBe(false);
    fail = false;
    await sink(failed("a:9"));
    await sink(failed("a:9"));
    expect(calls).toBe(2);
    expect(readFileSync(path, "utf8").trim().split("\n")).toHaveLength(1);
  });
});

describe("the remote authority archive never deletes a runner state", () => {
  const run = (args: string[]) => execFileSync("sh", ["-c", REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT, "paperclip-runner-authority-archive", ...args]).toString();
  it("moves the live runner state into the epoch archive", () => {
    const sessionRoot = temp(), runnerDir = join(sessionRoot, "runner"), epoch = join(sessionRoot, "authority-epochs", "epoch-aaaaaaaaaaaaaaaaaaaaaaaa");
    mkdirSync(runnerDir, { recursive: true });
    writeFileSync(join(runnerDir, "runner-state.json"), '{"a":1}');
    expect(Buffer.from(run([join(runnerDir, "runner-state.json"), epoch, join(epoch, "runner-state.json")]).trim(), "base64").toString()).toBe('{"a":1}');
    expect(existsSync(join(runnerDir, "runner-state.json"))).toBe(false);
    expect(readFileSync(join(epoch, "runner-state.json"), "utf8")).toBe('{"a":1}');
  });
  it("keeps a byte-identical live copy beside the archive instead of unlinking it", () => {
    const sessionRoot = temp(), runnerDir = join(sessionRoot, "runner"), epoch = join(sessionRoot, "authority-epochs", "epoch-bbbbbbbbbbbbbbbbbbbbbbbb");
    mkdirSync(runnerDir, { recursive: true }); mkdirSync(epoch, { recursive: true });
    writeFileSync(join(runnerDir, "runner-state.json"), '{"b":2}');
    writeFileSync(join(epoch, "runner-state.json"), '{"b":2}');
    run([join(runnerDir, "runner-state.json"), epoch, join(epoch, "runner-state.json")]);
    expect(existsSync(join(runnerDir, "runner-state.json"))).toBe(false);
    const kept = readdirSync(join(sessionRoot, "superseded-runner-states"));
    expect(kept).toHaveLength(1);
    expect(readFileSync(join(sessionRoot, "superseded-runner-states", kept[0]!), "utf8")).toBe('{"b":2}');
    // The epoch directory itself holds only its own runner state (the archive history validator allows nothing else there).
    expect(readdirSync(epoch)).toEqual(["runner-state.json"]);
  });
});

describe("the one attempt per owner: its states, in order, once", () => {
  it("starts at copied, advances to dispatch_consumed and then saved, each once and only in order", async () => {
    const b = box(), owner = randomUUID();
    await b.capture(owner);
    expect(lostBoxAttemptStates(b.root, owner)).toEqual(["copied"]);
    expect(() => advanceLostBoxAttempt(b.root, owner, "saved")).toThrow("lost_box_attempt_state_refused");
    advanceLostBoxAttempt(b.root, owner, "dispatch_consumed");
    expect(() => advanceLostBoxAttempt(b.root, owner, "dispatch_consumed")).toThrow("lost_box_attempt_state_refused");
    advanceLostBoxAttempt(b.root, owner, "saved");
    expect(lostBoxAttemptStates(b.root, owner)).toEqual(["copied", "dispatch_consumed", "saved"]);
    expect(() => advanceLostBoxAttempt(b.root, owner, "saved")).toThrow("lost_box_attempt_state_refused");
  });
  it("has no state for an owner nothing was captured for, and refuses to advance it", () => {
    const b = box(), owner = randomUUID();
    expect(lostBoxAttemptStates(b.root, owner)).toEqual([]);
    expect(() => advanceLostBoxAttempt(b.root, owner, "dispatch_consumed")).toThrow("lost_box_attempt_state_refused");
  });
  it("carries the exact cut (a digest of the Runner and provider states) the dispatch compares", async () => {
    const b = box();
    const { cutDigest } = await b.capture();
    expect(cutDigest).toMatch(/^[0-9a-f]{64}$/);
  });
});

describe("the empty accounting disposition of an owner cut before its first usage report", () => {
  const event = (sourceEventId: string) => ({ eventType: "turn.failed", sourceEventId, sourceSeq: 4, sourceInstanceId: "runner-1", runId: "run-owner", normalizedSessionId: "s", payload: {} }) as never;
  it("is written once per source id with zero usage, and a replay writes nothing", () => {
    const path = join(temp(), "events-run-owner.dispositions.jsonl");
    expect(recordLostBoxEmptyDisposition({ file: path, event: event("a:1"), reason: "native_usage_continuation_receipts_missing" })).toBe(true);
    expect(recordLostBoxEmptyDisposition({ file: path, event: event("a:1"), reason: "native_usage_continuation_receipts_missing" })).toBe(false);
    expect(recordLostBoxEmptyDisposition({ file: path, event: event("a:2"), reason: "native_usage_continuation_receipts_missing" })).toBe(true);
    const lines = readFileSync(path, "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(lines).toHaveLength(2);
    expect(lines[0]).toMatchObject({ kind: "empty_usage", sourceEventId: "a:1", usage: { inputTokens: 0, outputTokens: 0 }, eventType: "turn.failed", runId: "run-owner" });
  });
});
