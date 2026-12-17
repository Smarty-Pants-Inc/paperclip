import { createHash } from "node:crypto";
import { closeSync, existsSync, fstatSync, fsyncSync, openSync, readFileSync, readSync, writeSync } from "node:fs";
import { posix, resolve } from "node:path";
import { LOST_BOX_CUSTODY_ENTRY, lostBoxCustodyDirectories, writeLostBoxCustody, type LostBoxCustodyFile } from "./lost-box-custody.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { nativeInFlightTerminalIs } from "./native-accepted-outcome.js";

/**
 * Take the custody copy of a product-stopped box's owner from the box itself, before anything touches it (lost-box-custody.ts holds the writer and its rules):
 * - the Runner state and the provider state, byte for byte, read from the box (small files);
 * - the Pi session file: its first bytes are read to assert the header is version 3 (Pi appends to a version-3 file on resume and rewrites a version 1 or 2 file whole),
 *   and the whole file is copied ON THE BOX next to the session (read-only, sha256 of source and copy compared), its size and sha256 recorded here; a later check proves
 *   those bytes are still a byte prefix of the live file after the settle;
 * - the server's own control-plane journal for the owner, from the session root.
 * The commands run through the same command runner the box's other recovery reads use; nothing is deleted or rewritten on the box.
 */
export interface CustodyCommandRunner {
  execute(request: { command: string; args: string[]; bypassSession?: boolean; timeoutMs?: number }): Promise<{ exitCode: number | null; timedOut: boolean; stdout: string; stderr: string }>;
}

const PI_SESSION_MAX_BYTES = 64 * 1024 * 1024;
const SMALL_FILE_MAX_BYTES = 8 * 1024 * 1024;
const PI_HEADER_BYTES = 8192;

const READ_SCRIPT = 'set -eu; test -f "$1" || exit 2; test ! -L "$1" || exit 2; n=$(wc -c < "$1"); test "$n" -le "$2"; base64 < "$1"';
const HEAD_SCRIPT = 'set -eu; test -f "$1" || exit 2; test ! -L "$1" || exit 2; head -c "$2" "$1" | base64';
const COPY_SCRIPT = 'set -eu; test -f "$1" || exit 2; test ! -L "$1" || exit 2; src="$1"; dir="$2"; dest="$dir/session.jsonl"; umask 077; mkdir -p "$dir"; '
  + 'if test -e "$dest"; then test -f "$dest" && test ! -L "$dest" && cmp -s "$src" "$dest" || exit 3; else cp -p "$src" "$dest"; chmod 0400 "$dest"; fi; '
  + 'a=$(sha256sum "$src" | cut -d" " -f1); b=$(sha256sum "$dest" | cut -d" " -f1); test "$a" = "$b"; printf "%s %s\\n" "$a" "$(wc -c < "$dest")"';
const LIST_SCRIPT = 'set -eu; d="$1"; if test -d "$d" && test ! -L "$d"; then for f in "$d"/*; do if test -f "$f" && test ! -L "$f"; then basename "$f"; fi; done; fi; true';
const SLICE_SCRIPT = 'set -eu; test -f "$1" || exit 2; test ! -L "$1" || exit 2; tail -c +"$2" "$1" | head -c "$3" | base64';
const PI_SLICE_BYTES = 1024 * 1024;
const PREFIX_SCRIPT = 'set -eu; test -f "$1" || exit 2; test ! -L "$1" || exit 2; head -c "$2" "$1" | sha256sum | cut -d" " -f1';

async function run(runner: CustodyCommandRunner, script: string, args: string[], failure: string): Promise<string> {
  const result = await runner.execute({ command: "sh", args: ["-c", script, "paperclip-lost-box-custody", ...args], bypassSession: true, timeoutMs: 120_000 });
  if (result.exitCode !== 0 || result.timedOut) throw new Error(`lost_box_custody_${failure}`);
  return result.stdout;
}

const fromBase64 = (output: string) => Buffer.from(output.replace(/\s+/g, ""), "base64");

/** The version of a Pi session file's header line (null when the first line is not a session header). */
export function piSessionHeaderVersion(head: Uint8Array): number | null {
  const newline = Buffer.from(head).indexOf(10);
  if (newline < 0) return null;
  try {
    const header = JSON.parse(Buffer.from(head).subarray(0, newline).toString("utf8")) as { type?: unknown; version?: unknown };
    return header.type === "session" && typeof header.version === "number" ? header.version : null;
  } catch { return null; }
}

export interface LostBoxCustodyCapture { directory: string; /** sha256 over the Runner and provider state bytes as read: the exact cut, compared again at dispatch. */ cutDigest: string;
  /** The same cut as the idle-turn fence names it: the box-side check compares these four digests before it starts the Runner. */
  cut: { sessionHash: string; history: string; runner: string; provider: string };
  /** The id in the Pi session file's header (the provider session the history belongs to). */ piHeaderId: string; piSession: { path: string; copyPath: string; size: number; sha256: string } }

export async function captureLostBoxCustody(input: {
  runner: CustodyCommandRunner;
  /** The box's runner state directory (`.../sessions/<hash>/runner`). */
  remoteStateDirectory: string;
  /** The server's scoped session root. */
  root: string;
  ownerRunId: string;
  normalizedSessionId: string;
  /** The provider session the owner's checkpoint names: the Pi file's header must carry exactly this id before anything is kept, reaped or relaunched (a later save checks the same). */
  expectedProviderSessionId: string;
  providerStateFilename: string;
  /** Server-side files taken whole with the rest (for example the warm checkpoint, which a later step replaces): name in the custody directory and the path to read. */
  localFiles?: ReadonlyArray<{ name: string; path: string }>;
  /** Bytes the caller already holds that belong to the original (for example the database rows of the owner's controller checkpoint, as stored, before the restore projected them). */
  inlineFiles?: ReadonlyArray<{ name: string; bytes: Uint8Array; source: string }>;
  now?: Date;
}): Promise<LostBoxCustodyCapture> {
  // One relaunch per owner: an earlier attempt's marker refuses another (the box may be half settled); the box reading suspended is the ordinary path, decided before this.
  const markerDirectory = resolve(input.root, LOST_BOX_CUSTODY_ENTRY);
  const markerPath = resolve(markerDirectory, `${input.ownerRunId}.attempt`);
  if (existsSync(markerPath)) throw new Error("lost_box_custody_attempt_already_made");
  const sessionFile = posix.join(input.remoteStateDirectory, "pi-sessions", createHash("sha256").update(input.normalizedSessionId).digest("hex"), "session.jsonl");
  const head = fromBase64(await run(input.runner, HEAD_SCRIPT, [sessionFile, String(PI_HEADER_BYTES)], "pi_session_unreadable"));
  if (piSessionHeaderVersion(head) !== 3) throw new Error("lost_box_custody_pi_session_header_unsupported");
  const headerId = (() => {
    try { const bytes = Buffer.from(head); return String((JSON.parse(bytes.subarray(0, bytes.indexOf(10)).toString("utf8")) as { id?: unknown }).id ?? ""); } catch { return ""; }
  })();
  if (!input.expectedProviderSessionId || headerId !== input.expectedProviderSessionId) throw new Error("lost_box_custody_pi_session_not_the_owners");
  const runnerState = fromBase64(await run(input.runner, READ_SCRIPT, [posix.join(input.remoteStateDirectory, "runner-state.json"), String(SMALL_FILE_MAX_BYTES)], "runner_state_unreadable"));
  const providerState = fromBase64(await run(input.runner, READ_SCRIPT, [posix.join(input.remoteStateDirectory, input.providerStateFilename), String(SMALL_FILE_MAX_BYTES)], "provider_state_unreadable"));
  // The process-lineage journal and the process marker are removed by the reap that follows (the dead writer's lineage), so they are part of the original too.
  const lineageDirectory = posix.join(input.remoteStateDirectory, "process-lineage");
  const lineageNames = (await run(input.runner, LIST_SCRIPT, [lineageDirectory], "lineage_unreadable")).split("\n").map(name => name.trim()).filter(Boolean);
  if (lineageNames.length > 64 || lineageNames.some(name => !/^[A-Za-z0-9._-]{1,64}$/.test(name))) throw new Error("lost_box_custody_lineage_unreadable");
  const lineageFiles: LostBoxCustodyFile[] = [];
  for (const name of lineageNames) {
    lineageFiles.push({ name: `lineage-${name}`, source: `runner/process-lineage/${name}`,
      bytes: fromBase64(await run(input.runner, READ_SCRIPT, [posix.join(lineageDirectory, name), String(1024 * 1024)], "lineage_unreadable")) });
  }
  const marker = await input.runner.execute({ command: "sh", args: ["-c", READ_SCRIPT, "paperclip-lost-box-custody", posix.join(input.remoteStateDirectory, "runner-process.identity"), String(1024 * 1024)],
    bypassSession: true, timeoutMs: 120_000 });
  // The marker is part of the original and the reap that follows removes it: a read that failed or timed out is a refusal, never a silent omission.
  if (marker.exitCode !== 0 || marker.timedOut) throw new Error("lost_box_custody_process_marker_unreadable");
  lineageFiles.push({ name: "runner-process.identity", bytes: fromBase64(marker.stdout), source: "runner/runner-process.identity" });
  const copyDirectory = posix.join(posix.dirname(input.remoteStateDirectory), LOST_BOX_CUSTODY_ENTRY, input.ownerRunId);
  const copied = (await run(input.runner, COPY_SCRIPT, [sessionFile, copyDirectory], "pi_session_copy_failed")).trim().split(" ");
  const sha256 = copied[0] ?? "", size = Number(copied[1]);
  if (!/^[0-9a-f]{64}$/.test(sha256) || !Number.isSafeInteger(size) || size <= 0 || size > PI_SESSION_MAX_BYTES) throw new Error("lost_box_custody_pi_session_copy_failed");
  // The Pi session file itself, whole, in the custody directory (read from the box in slices, checked against the box-side hash): the object-store copy and any later comparison read it here.
  const piBytes = Buffer.alloc(size);
  for (let offset = 0; offset < size; offset += PI_SLICE_BYTES) {
    const length = Math.min(PI_SLICE_BYTES, size - offset);
    const slice = fromBase64(await run(input.runner, SLICE_SCRIPT, [sessionFile, String(offset + 1), String(length)], "pi_session_unreadable"));
    if (slice.length !== length) throw new Error("lost_box_custody_pi_session_unreadable");
    slice.copy(piBytes, offset);
  }
  if (createHash("sha256").update(piBytes).digest("hex") !== sha256) throw new Error("lost_box_custody_pi_session_changed_while_copied");
  const files: LostBoxCustodyFile[] = [
    { name: "pi-session.jsonl", bytes: piBytes, source: "pi-sessions" },
    { name: "runner-state.json", bytes: runnerState, source: "runner/runner-state.json" },
    { name: input.providerStateFilename, bytes: providerState, source: `runner/${input.providerStateFilename}` },
    { name: "pi-session.sha256.json", bytes: Buffer.from(JSON.stringify({ source: sessionFile, copy: posix.join(copyDirectory, "session.jsonl"), size, sha256 })), source: "pi-sessions" },
  ];
  files.push(...lineageFiles);
  for (const inline of input.inlineFiles ?? []) files.push({ name: inline.name, bytes: inline.bytes, source: inline.source });
  for (const local of input.localFiles ?? []) {
    if (existsSync(local.path)) files.push({ name: local.name, bytes: readFileSync(local.path), source: local.name });
  }
  try { files.push({ name: "control-plane-state.json", bytes: readFileSync(resolve(input.root, "control-plane", "control-plane-state.json")), source: "control-plane/control-plane-state.json" }); }
  catch { throw new Error("lost_box_custody_journal_unreadable"); }
  const { directory } = writeLostBoxCustody({ root: input.root, ownerRunId: input.ownerRunId, files, ...(input.now ? { now: input.now } : {}) });
  // The one-try marker is its OWN exclusive-create file, written after the original is safe and before anything touches the box (the caller relaunches only after this returns): a
  // later attempt finds it and refuses, and its copy would be a later state, never the original. It is not part of the hash-named, verified custody directory.
  try {
    const descriptor = openSync(markerPath, "wx", 0o600);
    try { writeSync(descriptor, `${JSON.stringify({ state: "copied", ownerRunId: input.ownerRunId, custody: directory, at: (input.now ?? new Date()).toISOString() })}\n`); } finally { closeSync(descriptor); }
  } catch { throw new Error("lost_box_custody_attempt_already_made"); }
  const hex = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");
  let piHeaderId = "";
  try { piHeaderId = String((JSON.parse(Buffer.from(head).subarray(0, Buffer.from(head).indexOf(10)).toString("utf8")) as { id?: unknown }).id ?? ""); } catch { /* refused below */ }
  if (!piHeaderId) throw new Error("lost_box_custody_pi_session_header_unsupported");
  return { directory, cut: { sessionHash: createHash("sha256").update(input.normalizedSessionId).digest("hex"), history: sha256, runner: hex(runnerState), provider: hex(providerState) },
    piHeaderId, cutDigest: createHash("sha256").update(runnerState).update("\n").update(providerState).digest("hex"), piSession: { path: sessionFile, copyPath: posix.join(copyDirectory, "session.jsonl"), size, sha256 } };
}

/**
 * One complete line, durable before this returns: written in full (a short write continues until every byte is out, and a zero-byte write is an error), then synced. A file whose
 * last line is torn (no trailing newline) keeps its torn bytes as they are: the new line starts on its own line after them, so earlier evidence is never overwritten or glued to.
 */
export function appendLostBoxLineDurably(file: string, text: string): void {
  const descriptor = openSync(file, "a+", 0o600);
  try {
    const size = fstatSync(descriptor).size;
    let prefix = "";
    if (size > 0) {
      const last = Buffer.alloc(1);
      if (readSync(descriptor, last, 0, 1, size - 1) !== 1) throw new Error("lost_box_custody_log_unreadable");
      if (last[0] !== 10) prefix = "\n";
    }
    const data = Buffer.from(`${prefix}${text}\n`);
    for (let written = 0; written < data.length;) {
      const count = writeSync(descriptor, data, written, data.length - written);
      if (!(count > 0)) throw new Error("lost_box_custody_log_short_write");
      written += count;
    }
    fsyncSync(descriptor);
  } finally { closeSync(descriptor); }
}

/** After the settle: the recorded bytes of the Pi session file are still a byte prefix of the live file (Pi only appends to a version-3 file). */
export async function lostBoxPiSessionStillHasPrefix(runner: CustodyCommandRunner, capture: LostBoxCustodyCapture["piSession"]): Promise<boolean> {
  try {
    return (await run(runner, PREFIX_SCRIPT, [capture.path, String(capture.size)], "pi_session_prefix_unreadable")).trim() === capture.sha256;
  } catch { return false; }
}

const LOST_BOX_EVENT_TYPES: ReadonlySet<string> = new Set(["runner.reconciled", "harness.diagnostic", "session.resumed", "session.reconciled"]);
/** The Runner closes the vanished turn with exactly this ordered tail: the fallback result proposal, the turn's failure, the failed run terminal. Each is admitted only in that place. */
const LOST_BOX_CLOSURE_TYPES: ReadonlySet<string> = new Set(["run.result.proposed", "turn.failed", "run.terminal"]);

/**
 * A run bound to a completion contract has its vanished turn closed by the Runner itself: a synthetic result proposal that claims nothing (runnerFallback, objective not satisfied,
 * needs review) and a failed run terminal. Those two exact shapes are the Runner's own closure of the cut turn, never a business result; anything else of these types is refused.
 */
function isRunnerFallbackClosure(event: PrpEvent): boolean {
  const payload = (event as { payload?: Record<string, unknown> }).payload;
  if (!payload || typeof payload !== "object") return false;
  if (event.eventType === ("run.result.proposed" as string)) {
    const claim = payload.completionClaim as { objectiveSatisfied?: unknown } | undefined;
    return payload.runnerFallback === true && claim?.objectiveSatisfied === false && payload.reportedWorkDisposition === "needs_review";
  }
  if (event.eventType === ("run.terminal" as string)) {
    return nativeInFlightTerminalIs(payload, { run: "failed", turn: "failed", disposition: "needs_review" });
  }
  return false;
}

/**
 * The one place that decides what the suspend-only relaunch of a product-stopped box's owner may emit. Only the owner's known maintenance tail is set aside; any other event
 * type, and any usage report, REFUSES the settle (the handler throws, so the control plane does not commit it and the relaunch fails closed). Each event is recorded once,
 * keyed by its source id (a repeat, even after a restart, is a no-op), whole and with the owner's own producer identity, one JSON line each beside the custody copy.
 */
export function createLostBoxEventSink(input: { file: string; ownerRunId: string;
  /** The provider turn the cut left open (the debt check requires one): the owner's turn.failed must name exactly it. Read when an event arrives. */
  vanishedTurnId: () => string | undefined;
  /** Present only after the executor proved a HELD RESULT on the kept original: the owner's closure is then the Runner's own recovered terminal (no turn failure, no fallback proposal),
   * judged against the filed proposal's disposition. Absent, the fallback closure above is the only closure admitted. */
  heldResult?: () => { proposalDisposition: string } | undefined; onRecorded?: (event: PrpEvent, count: number) => void;
  /** Runs once per new event, after it is validated and before it is recorded: the owner's own accounting disposition. If it throws, nothing is recorded and a replay retries it. */
  beforeRecord?: (event: PrpEvent) => Promise<void> }) {
  let seen: Map<string, string> | undefined;
  // The owner's event types in the order they were kept (the log's own order, so a restart sees what an earlier attempt kept).
  let order: Array<{ type: string; body: Record<string, unknown> }> | undefined;
  const digest = (text: string) => createHash("sha256").update(text).digest("hex");
  const loaded = () => {
    if (seen) return seen;
    seen = new Map<string, string>();
    order = [];
    if (existsSync(input.file)) for (const line of readFileSync(input.file, "utf8").split("\n")) {
      if (!line.trim()) continue;
      try {
        const parsed = JSON.parse(line) as { sourceEventId?: unknown; frameDigest?: unknown; envelope?: { payload?: { eventType?: unknown; payload?: unknown } } };
        if (typeof parsed.sourceEventId === "string" && typeof parsed.frameDigest === "string") {
          seen.set(parsed.sourceEventId, parsed.frameDigest);
          const body = parsed.envelope?.payload?.payload;
          order.push({ type: String(parsed.envelope?.payload?.eventType ?? ""), body: body && typeof body === "object" ? body as Record<string, unknown> : {} });
        }
      } catch { /* a torn last line is not an event */ }
    }
    return seen;
  };
  const kept = () => { loaded(); return order!; };
  return async (event: PrpEvent, envelope?: Record<string, unknown>): Promise<void> => {
    if (event.runId !== input.ownerRunId) throw new Error("lost_box_settle_event_of_another_run");
    const type = event.eventType as string;
    if (type === "usage.reported" || !(LOST_BOX_EVENT_TYPES.has(type) || LOST_BOX_CLOSURE_TYPES.has(type))) throw new Error("lost_box_settle_unexpected_event");
    if (typeof event.sourceEventId !== "string" || !event.sourceEventId) throw new Error("lost_box_settle_event_unidentified");
    // The whole wire frame is what the Runner sent: its protocol and the six identity fields are part of the original. A frame that is missing, is not an event frame, names another run,
    // or carries a different event than the one handed over is refused, so what is kept is what the control plane would have committed.
    if (!envelope || envelope.kind !== "event" || envelope.runId !== input.ownerRunId || JSON.stringify(envelope.payload) !== JSON.stringify(event)) throw new Error("lost_box_settle_event_envelope_invalid");
    const known = loaded();
    const frameDigest = digest(JSON.stringify(envelope));
    // A replay of an event already kept (same source id, same frame) is judged by the first time, not again.
    const replay = known.has(event.sourceEventId);
    // The same source id again must be the same frame (a replay after a crash between commit and acknowledgement): any other bytes under that id are a conflict, refused.
    if (replay) {
      if (known.get(event.sourceEventId) !== frameDigest) throw new Error("lost_box_settle_event_conflict");
      return;
    }
    if (LOST_BOX_CLOSURE_TYPES.has(type)) {
      // The closure is the vanished turn's and only it: judged against what was kept before it, in order.
      const turnId = input.vanishedTurnId();
      const before = kept();
      const kinds = before.map(entry => entry.type);
      const last = kinds[kinds.length - 1], beforeLast = kinds[kinds.length - 2];
      const closureSeen = kinds.some(kind => LOST_BOX_CLOSURE_TYPES.has(kind));
      const held = input.heldResult?.();
      const unexpected = () => { throw new Error("lost_box_settle_unexpected_event"); };
      if (!turnId) unexpected();
      if (held) {
        // A held result's closure is the Runner's own recovered terminal, right after it reconciled the vanished turn: no turn failure, no fallback proposal, once.
        const reconciled = before[before.length - 1]?.body ?? {};
        const body = (event.payload ?? {}) as Record<string, unknown>;
        if (!(type === "run.terminal" && !closureSeen && last === "session.reconciled" && reconciled.previousProviderTurnId === turnId && reconciled.activeProviderTurnId == null
          && body.provider === "pi_rpc" && nativeInFlightTerminalIs(body, { run: "succeeded", turn: "completed", disposition: held.proposalDisposition }))) unexpected();
      } else {
      if (type === "run.result.proposed" && !(isRunnerFallbackClosure(event) && !closureSeen)) unexpected();
      // the proposal, when there is one, is immediately before the failure; without a completion contract there is none
      if (type === "turn.failed" && !((event.payload as { providerTurnId?: unknown } | undefined)?.providerTurnId === turnId && !kinds.includes("turn.failed")
        && (kinds.includes("run.result.proposed") ? last === "run.result.proposed" : !closureSeen))) unexpected();
      if (type === "run.terminal" && !(isRunnerFallbackClosure(event) && last === "turn.failed" && beforeLast === "run.result.proposed" && !kinds.includes("run.terminal"))) unexpected();
      }
    }
    await input.beforeRecord?.(event);
    // Durable before this resolves: the control plane awaits this handler before it commits and acknowledges the event.
    appendLostBoxLineDurably(input.file, JSON.stringify({ sourceEventId: event.sourceEventId, sourceSeq: event.sourceSeq, frameDigest, envelope }));
    known.set(event.sourceEventId, frameDigest);
    kept().push({ type, body: event.payload && typeof event.payload === "object" ? event.payload as Record<string, unknown> : {} });
    input.onRecorded?.(event, known.size);
  };
}

/** The states of the one attempt per owner, in order: the original is kept (copied), the relaunch is about to be dispatched (dispatch_consumed), the settle is saved and verified (saved). */
export type LostBoxAttemptState = "copied" | "dispatch_consumed" | "saved";
const ATTEMPT_ORDER: readonly LostBoxAttemptState[] = ["copied", "dispatch_consumed", "saved"];

export function lostBoxAttemptStates(root: string, ownerRunId: string): LostBoxAttemptState[] {
  const path = resolve(root, LOST_BOX_CUSTODY_ENTRY, `${ownerRunId}.attempt`);
  if (!existsSync(path)) return [];
  const states: LostBoxAttemptState[] = [];
  for (const line of readFileSync(path, "utf8").split("\n")) {
    if (!line.trim()) continue;
    try { const state = (JSON.parse(line) as { state?: unknown }).state; if (ATTEMPT_ORDER.includes(state as LostBoxAttemptState)) states.push(state as LostBoxAttemptState); } catch { /* a torn line is not a state */ }
  }
  return states;
}

/** Advance the attempt to the next state, exactly once and in order (an append to the owner's own marker; nothing is rewritten): any other move is refused. */
export function advanceLostBoxAttempt(root: string, ownerRunId: string, to: Exclude<LostBoxAttemptState, "copied">, now: Date = new Date()): void {
  const states = lostBoxAttemptStates(root, ownerRunId);
  if (states[states.length - 1] !== ATTEMPT_ORDER[ATTEMPT_ORDER.indexOf(to) - 1] || states.includes(to)) throw new Error("lost_box_attempt_state_refused");
  appendLostBoxLineDurably(resolve(root, LOST_BOX_CUSTODY_ENTRY, `${ownerRunId}.attempt`), JSON.stringify({ state: to, at: now.toISOString() }));
}

/**
 * A cut owner that never reported usage has nothing to charge: its maintenance tail takes an EMPTY disposition (zero usage), written once per source id beside the events log and
 * deduplicated like it. Returns true when this call wrote it (false for a replay). Never a refusal: a cut before the first usage report is settled too.
 */
export function recordLostBoxEmptyDisposition(input: { file: string; event: PrpEvent; reason: string; now?: Date }): boolean {
  const seen = new Set<string>();
  if (existsSync(input.file)) for (const line of readFileSync(input.file, "utf8").split("\n")) {
    if (!line.trim()) continue;
    try { const id = (JSON.parse(line) as { sourceEventId?: unknown }).sourceEventId; if (typeof id === "string") seen.add(id); } catch { /* a torn line is no id */ }
  }
  if (seen.has(input.event.sourceEventId)) return false;
  appendLostBoxLineDurably(input.file, JSON.stringify({ kind: "empty_usage", reason: input.reason, sourceEventId: input.event.sourceEventId, sourceSeq: input.event.sourceSeq,
    eventType: input.event.eventType, runId: input.event.runId, usage: { inputTokens: 0, outputTokens: 0 }, at: (input.now ?? new Date()).toISOString() }));
  return true;
}
