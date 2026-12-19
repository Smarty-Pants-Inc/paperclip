// A failed box write leaves the controller holding the original command. Keep
// its private copy independent of the ordinary session backup and display log.
import { createHash, randomUUID } from "node:crypto";
import { closeSync, constants, fchmodSync, fstatSync, fsyncSync, linkSync, lstatSync, mkdirSync, openSync, readFileSync, readSync, realpathSync,
  unlinkSync, writeFileSync, writeSync } from "node:fs";
import { isAbsolute, join, resolve } from "node:path";
import type { DurableRecoveryCoreCommand, DurableRecoveryIdentity } from "./prp-transport-types.js";

const sha = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");
const record = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === "object" && !Array.isArray(v);
const hex = (v: unknown): v is string => typeof v === "string" && /^[0-9a-f]{64}$/.test(v);
const code = "tool_output_custody_write_failed";
const manifest = "manifest-controller.jsonl";
// Only this pre-provisioned reader group may receive a copy, never the
// controller process's default group or the group of an arbitrary mount.
const readerGid = 2701;

function evidence(origin: DurableRecoveryIdentity, command: DurableRecoveryCoreCommand, inputEventSha256: string | undefined) {
  if (!hex(inputEventSha256)) return;
  const { payload, result } = command;
  const failure = result?.result;
  if (command.type !== "semantic_tool.result" || command.status !== "failed" || result?.status !== "failed"
    || command.commandId !== result.commandId || command.controllerSeq !== result.controllerSeq || result.commandType !== command.type
    || !record(failure) || failure.code !== "command_execution_failed" || failure.classification !== code
    || !record(failure.runnerDigest) || !hex(failure.runnerDigest.serdeSha256)
    || !Number.isSafeInteger(failure.runnerDigest.serdeBytes) || Number(failure.runnerDigest.serdeBytes) <= 0
    || !record(payload.correlation) || payload.sourceEventType !== "semantic_tool.input" || !hex(payload.inputDigest)
    || typeof payload.sourceEventId !== "string" || typeof payload.operationId !== "string" || typeof payload.callId !== "string"
    || typeof payload.isError !== "boolean" || !("result" in payload) || payload.payloadDigest !== undefined) return;
  const { runId, normalizedSessionId, runnerInstanceId, turnId, itemId } = origin;
  if (payload.correlation.runId !== runId || payload.correlation.normalizedSessionId !== normalizedSessionId
    || payload.correlation.turnId !== turnId || payload.correlation.itemId !== itemId) return;
  const { serdeBytes, serdeSha256 } = failure.runnerDigest;
  // Byte length cannot reveal whether the replay store accepted the result.
  // Delivery is about the provider send, not the later archival receipt.
  const { custodyKind: kind, disposition } = failure;
  if ((kind !== "error_result" && kind !== "inline_result" && kind !== "bridge_result")
    || (disposition !== "undelivered" && disposition !== "delivered" && disposition !== "orphan"
      && disposition !== "settled_after_turn" && disposition !== "replaced")) return;
  const identity = { callEpoch: payload.sourceEventId, callId: payload.callId, inputDigest: payload.inputDigest,
    itemId, kind, normalizedSessionId, operationId: payload.operationId, runId, runnerInstanceId,
    sourceEventId: payload.sourceEventId, sourceEventType: payload.sourceEventType, turnId };
  const admissionKeySha256 = sha(JSON.stringify(identity, Object.keys(identity).sort()));
  const bytes = Buffer.from(JSON.stringify(payload.result));
  const fileName = `${admissionKeySha256}.${kind}.json`;
  return { bytes, fileName, facts: { admissionKeySha256, identity, inputEventSha256, commandId: command.commandId, kind, disposition,
    runId, normalizedSessionId, operationId: payload.operationId, inputDigest: payload.inputDigest,
    representation: "js_json_stringify_v1", runnerDigest: { serdeBytes, serdeSha256 },
    bodyBytes: bytes.length, bodySha256: sha(bytes), pendingPath: `pending/${fileName}`, manifest, failure: "local_writer" } };
}

function syncDirectory(path: string) {
  const fd = openSync(path, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try { fsyncSync(fd); } finally { closeSync(fd); }
}

// A pre-provisioned setgid subtree grants the dedicated catch-up group
// read-only access. Never widen trace-custody itself or an existing file.
function privateChild(parent: string, name: string, create = true) {
  const path = join(parent, name);
  const owner = lstatSync(parent);
  const inherited = name !== "trace-custody" && (owner.mode & 0o7777) === 0o2750;
  const shared = inherited && owner.gid === readerGid;
  if (create) {
    try {
      mkdirSync(path, { mode: 0o700 });
      if (inherited) {
        const fd = openSync(path, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
        try {
          if (fstatSync(fd).gid !== owner.gid) throw new Error(code);
          fchmodSync(fd, shared ? 0o2750 : 0o700); fsyncSync(fd);
        } finally { closeSync(fd); }
      }
      syncDirectory(parent);
    } catch (error) { if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error; }
  }
  const st = lstatSync(path), mode = st.mode & 0o7777;
  if (!st.isDirectory() || st.uid !== process.geteuid?.()) throw new Error(code);
  if (name === "tool-outputs-v1" && mode === 0o2750) {
    if (st.gid !== readerGid && create) process.emitWarning("tool_output_custody_reader_group_mismatch");
    return path;
  }
  if (shared ? (mode !== 0o2750 || st.gid !== owner.gid) : mode !== 0o700) throw new Error(code);
  return path;
}

function fileMode(dir: string, fd: number, created = false) {
  const parent = lstatSync(dir), st = fstatSync(fd);
  const shared = (parent.mode & 0o7777) === 0o2750 && parent.gid === readerGid;
  if (!st.isFile() || st.nlink !== 1 || st.uid !== process.geteuid?.() || (shared && st.gid !== parent.gid)) throw new Error(code);
  if (created && shared) fchmodSync(fd, 0o640);
  if ((fstatSync(fd).mode & 0o7777) !== (shared ? 0o640 : 0o600)) throw new Error(code);
}

function spool(session: string, runId: string, create = false) {
  const home = process.env.PAPERCLIP_HOME;
  if (!home || !isAbsolute(home) || realpathSync(home) !== resolve(home) || !/^[a-f0-9-]{36}$/.test(runId)) throw new Error(code);
  return ["trace-custody", "tool-outputs-v1", sha(session), runId].reduce((parent, name) => privateChild(parent, name, create), home);
}

function append(dir: string, line: unknown) {
  const path = join(dir, manifest), flags = constants.O_WRONLY | constants.O_APPEND | constants.O_NOFOLLOW | constants.O_NONBLOCK;
  let fd: number, created = false;
  try { fd = openSync(path, flags | constants.O_CREAT | constants.O_EXCL, 0o600); created = true; }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
    fd = openSync(path, flags);
  }
  try {
    fileMode(dir, fd, created);
    const bytes = Buffer.from(`${JSON.stringify(line)}\n`);
    if (writeSync(fd, bytes) !== bytes.length) throw new Error(code);
    fsyncSync(fd);
  } finally { closeSync(fd); }
  syncDirectory(dir);
}

/** Only this controller writes a hold. Never take one from a peer's command
 * result. Publish before the journal save so its flushed pin cannot precede the bytes. */
export function persistToolOutputHold(origin: DurableRecoveryIdentity, command: DurableRecoveryCoreCommand, inputEventSha256: string | undefined) {
  if (process.env.PAPERCLIP_TOOL_OUTPUT_CUSTODY !== "1") return;
  const proof = evidence(origin, command, inputEventSha256);
  if (!proof) return;
  const { facts, bytes, fileName } = proof;
  const dir = spool(origin.normalizedSessionId, origin.runId, true);
  const intentId = randomUUID(), stagedAt = new Date().toISOString();
  const hold = { ...facts, intentId, stagedAt, failedAt: stagedAt };
  append(dir, { intentId, fileName, identity: facts.identity, inputEventSha256, state: "staging", bodyBytes: facts.bodyBytes,
    bodySha256: facts.bodySha256, commandId: command.commandId, runnerDigest: facts.runnerDigest });
  const pending = privateChild(dir, "pending"), temporary = join(pending, `.${intentId}.tmp`);
  const encoded = Buffer.from(JSON.stringify({ schema: "trace.tool-output.v1", ...facts.identity, inputEventSha256, disposition: facts.disposition,
    commandId: command.commandId, representation: facts.representation, bytes: facts.bodyBytes, sha256: facts.bodySha256,
    isError: command.payload.isError, recordedAt: command.issuedAt, body: bytes.toString("base64"), runnerDigest: facts.runnerDigest }));
  const fd = openSync(temporary, "wx", 0o600);
  try { fileMode(pending, fd, true); writeFileSync(fd, encoded); fsyncSync(fd); } finally { closeSync(fd); }
  try { linkSync(temporary, join(pending, fileName)); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
    const existing = openSync(join(pending, fileName), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
      const st = fstatSync(existing), previous = Buffer.alloc(encoded.length);
      fileMode(pending, existing);
      if (st.size !== encoded.length || readSync(existing, previous) !== encoded.length || !previous.equals(encoded)) throw new Error(code);
    } finally { closeSync(existing); }
  }
  syncDirectory(pending);
  unlinkSync(temporary);
  syncDirectory(pending);
  if (lstatSync(join(pending, fileName)).nlink !== 1) throw new Error(code);
  append(dir, { intentId, state: "staged", archivedJsonBytes: encoded.length, archivedJsonSha256: sha(encoded) });
  return hold;
}

type Row = Record<string, unknown>;

// On a cold attachment the old authority has already been archived. Read the
// controller's journal, never a marker supplied by the box or a tool.
function journal(dir: string): Row[] {
  const fd = openSync(join(dir, manifest), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const st = fstatSync(fd);
    fileMode(dir,fd);
    if (st.size > 16 * 1024 * 1024) throw new Error(code);
    const text = readFileSync(fd, "utf8");
    if (!text.endsWith("\n")) throw new Error(code);
    return text.slice(0, -1).split("\n").map(line => {
      const row: unknown = JSON.parse(line);
      if (!record(row)) throw new Error(code);
      return row;
    });
  } finally { closeSync(fd); }
}

function keyFor(row: Row) {
  if (!record(row.identity)) throw new Error(code);
  return sha(JSON.stringify(row.identity, Object.keys(row.identity).sort()));
}

/** Call only after the persistence callback commits this exact command. A
 * staging intent without that commit cannot authorize a later disposition. */
export function mirrorCommittedHold(origin: DurableRecoveryIdentity, command: DurableRecoveryCoreCommand) {
  const hold = command.toolOutputHold;
  if (!hold || !hex(hold.inputEventSha256) || !hasBoundToolOutputHold(origin, command, hold.inputEventSha256)) throw new Error(code);
  const dir = spool(origin.normalizedSessionId, origin.runId);
  const rows = journal(dir).filter(row => row.intentId === hold.intentId);
  const [start, staged, pin] = rows;
  if (!start || start.state !== "staging" || start.commandId !== command.commandId || start.inputEventSha256 !== hold.inputEventSha256
    || start.bodySha256 !== hold.bodySha256 || start.bodyBytes !== hold.bodyBytes || keyFor(start) !== hold.admissionKeySha256
    || staged?.state !== "staged") throw new Error(code);
  if (!pin) append(dir, { state: "pinned", intentId: hold.intentId, commandId: command.commandId, admissionKeySha256: hold.admissionKeySha256 });
  else if (pin.state !== "pinned" || pin.commandId !== command.commandId || pin.admissionKeySha256 !== hold.admissionKeySha256) throw new Error(code);
}

export type ToolOutputRefusal = {
  runId: string; code: "tool_output_custody_disposition_unmatched"; ref: string;
};

// This evidence belongs to B, not A's debt. Never copy tool text or take an
// intent id from the box. A replay of B's checkpoint reuses the same marker.
function markUnmatched(origin: DurableRecoveryIdentity, ref: string) {
  const dir = spool(origin.normalizedSessionId, origin.runId, true);
  let rows: Row[];
  try { rows = journal(dir); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    rows = [];
  }
  if (!rows.some(row => row.state === "held" && row.failure === "disposition_unmatched" && row.ref === ref)) {
    append(dir, {state:"held",failure:"disposition_unmatched",intentId:randomUUID(),ref});
  }
}

export function recordHeldExpiries(origin: DurableRecoveryIdentity, command: DurableRecoveryCoreCommand,
  controllerSourceEnabled: boolean): ToolOutputRefusal[] {
  const result = command.result?.result;
  if (command.type !== "run.attach" || command.status !== "completed" || command.result?.status !== "completed"
    || command.result.commandId !== command.commandId || command.result.commandType !== command.type
    || command.result.controllerSeq !== command.controllerSeq || !record(result) || !Array.isArray(result.expiredAfterHold)) return [];
  const unsaved = new Map<string, ToolOutputRefusal>();
  for (const expiry of result.expiredAfterHold) {
    try {
      if (!record(expiry) || expiry.disposition !== "expired_after_hold" || typeof expiry.runId !== "string" || expiry.runId === origin.runId) throw new Error(code);
      const dir = spool(origin.normalizedSessionId, expiry.runId);
      const rows = journal(dir);
      // A crash before checkpoint commit leaves staging + staged, but no
      // pin. The replay may have committed a different intent for this call.
      const chains = new Map<string, Row[]>();
      for (const row of rows) {
        if (typeof row.intentId !== "string") throw new Error(code);
        const chain = chains.get(row.intentId) ?? [];
        chain.push(row);
        chains.set(row.intentId, chain);
      }
      const committed = [...chains.values()].filter(([row, staged, pin]) => row?.state === "staging"
        && row.commandId === expiry.commandId && record(row.identity)
        && row.identity.normalizedSessionId === origin.normalizedSessionId && row.identity.runId === expiry.runId
        && row.identity.sourceEventId === expiry.sourceEventId && row.identity.callId === expiry.callId && row.identity.operationId === expiry.operationId
        && staged?.state === "staged" && pin?.state === "pinned" && pin.commandId === expiry.commandId
        && pin.admissionKeySha256 === keyFor(row));
      if (committed.length !== 1 || committed[0]!.length > 4) throw new Error(code);
      const [start, , , prior] = committed[0]!;
      if (!start) throw new Error(code);
      const admissionKeySha256 = keyFor(start);
      if (!prior) append(dir, { state: "disposition", intentId: start.intentId, commandId: expiry.commandId, runId: expiry.runId,
        disposition: "expired_after_hold", admissionKeySha256, at: new Date().toISOString() });
      else if (prior.state !== "disposition" || prior.disposition !== "expired_after_hold" || prior.admissionKeySha256 !== admissionKeySha256
        || prior.runId !== expiry.runId || prior.commandId !== expiry.commandId) throw new Error(code);
    } catch {
      // A stays held, B stays attached. An unavailable controller spool needs
      // the independent, durable run-result channel, not just a log warning.
      const ref = sha(JSON.stringify(record(expiry)
        ? [expiry.runId,expiry.commandId,expiry.sourceEventId,expiry.callId,expiry.operationId]
        : [origin.runId,command.commandId,"malformed"]));
      try {
        // Only the server knows if this installation scans controller files.
        if (!controllerSourceEnabled) throw new Error(code);
        markUnmatched(origin, ref);
      } catch {
        unsaved.set(ref,{runId:origin.runId,code:"tool_output_custody_disposition_unmatched",ref});
      }
    }
  }
  return [...unsaved.values()];
}

export function hasBoundToolOutputHold(origin: DurableRecoveryIdentity, command: DurableRecoveryCoreCommand, inputEventSha256: string | undefined) {
  const hold = command.toolOutputHold, proof = evidence(origin, command, inputEventSha256);
  if (!hold || !proof || typeof hold.intentId !== "string" || !/^[a-f0-9-]{36}$/.test(hold.intentId)) return false;
  return Object.entries(proof.facts).every(([key, value]) => JSON.stringify(hold[key]) === JSON.stringify(value));
}
