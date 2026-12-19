// A failed box write leaves the controller holding the original command. Keep
// its private copy independent of the ordinary session backup and display log.
import { createHash, randomUUID } from "node:crypto";
import { closeSync, constants, fstatSync, fsyncSync, linkSync, lstatSync, mkdirSync, openSync, readSync, realpathSync,
  unlinkSync, writeFileSync, writeSync } from "node:fs";
import { isAbsolute, join, resolve } from "node:path";
import type { DurableRecoveryCoreCommand, DurableRecoveryIdentity } from "./prp-transport-types.js";

const sha = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");
const record = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === "object" && !Array.isArray(v);
const hex = (v: unknown): v is string => typeof v === "string" && /^[0-9a-f]{64}$/.test(v);
const code = "tool_output_custody_write_failed";
const manifest = "manifest-controller.jsonl";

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
  const kind = payload.isError ? "error_result" : Number(serdeBytes) < 1024 ? "inline_result" : "bridge_result";
  const identity = { callEpoch: payload.sourceEventId, callId: payload.callId, inputDigest: payload.inputDigest,
    itemId, kind, normalizedSessionId, operationId: payload.operationId, runId, runnerInstanceId,
    sourceEventId: payload.sourceEventId, sourceEventType: payload.sourceEventType, turnId };
  const admissionKeySha256 = sha(JSON.stringify(identity, Object.keys(identity).sort()));
  const bytes = Buffer.from(JSON.stringify(payload.result));
  const fileName = `${admissionKeySha256}.${kind}.json`;
  return { bytes, fileName, facts: { admissionKeySha256, identity, inputEventSha256, commandId: command.commandId, kind,
    runId, normalizedSessionId, operationId: payload.operationId, inputDigest: payload.inputDigest,
    representation: "js_json_stringify_v1", runnerDigest: { serdeBytes, serdeSha256 },
    bodyBytes: bytes.length, bodySha256: sha(bytes), pendingPath: `pending/${fileName}`, manifest, failure: "local_writer" } };
}

function syncDirectory(path: string) {
  const fd = openSync(path, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try { fsyncSync(fd); } finally { closeSync(fd); }
}

function privateChild(parent: string, name: string) {
  const path = join(parent, name);
  try { mkdirSync(path, { mode: 0o700 }); syncDirectory(parent); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error; }
  const st = lstatSync(path);
  if (!st.isDirectory() || (st.mode & 0o7777) !== 0o700 || st.uid !== process.geteuid?.()) throw new Error(code);
  return path;
}

function append(dir: string, line: unknown) {
  const fd = openSync(join(dir, manifest), constants.O_CREAT | constants.O_WRONLY | constants.O_APPEND | constants.O_NOFOLLOW | constants.O_NONBLOCK, 0o600);
  try {
    const st = fstatSync(fd), bytes = Buffer.from(`${JSON.stringify(line)}\n`);
    if (!st.isFile() || st.nlink !== 1 || st.uid !== process.geteuid?.() || (st.mode & 0o7777) !== 0o600
      || writeSync(fd, bytes) !== bytes.length) throw new Error(code);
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
  const home = process.env.PAPERCLIP_HOME;
  if (!home || !isAbsolute(home) || realpathSync(home) !== resolve(home) || !/^[a-f0-9-]{36}$/.test(origin.runId)) throw new Error(code);
  const dir = ["trace-custody", "tool-outputs-v1", sha(origin.normalizedSessionId), origin.runId].reduce(privateChild, home);
  const intentId = randomUUID(), stagedAt = new Date().toISOString();
  const hold = { ...facts, intentId, stagedAt, failedAt: stagedAt };
  append(dir, { intentId, fileName, identity: facts.identity, inputEventSha256, state: "staging", bodyBytes: facts.bodyBytes,
    bodySha256: facts.bodySha256, commandId: command.commandId, runnerDigest: facts.runnerDigest });
  const pending = privateChild(dir, "pending"), temporary = join(pending, `.${intentId}.tmp`);
  const encoded = Buffer.from(JSON.stringify({ schema: "trace.tool-output.v1", ...facts.identity, inputEventSha256, disposition: "undelivered",
    commandId: command.commandId, representation: facts.representation, bytes: facts.bodyBytes, sha256: facts.bodySha256,
    isError: command.payload.isError, recordedAt: command.issuedAt, body: bytes.toString("base64"), runnerDigest: facts.runnerDigest }));
  const fd = openSync(temporary, "wx", 0o600);
  try { writeFileSync(fd, encoded); fsyncSync(fd); } finally { closeSync(fd); }
  try { linkSync(temporary, join(pending, fileName)); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
    const existing = openSync(join(pending, fileName), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
      const st = fstatSync(existing), previous = Buffer.alloc(encoded.length);
      if (!st.isFile() || st.size !== encoded.length || st.uid !== process.geteuid?.() || (st.mode & 0o7777) !== 0o600
        || readSync(existing, previous) !== encoded.length || !previous.equals(encoded)) throw new Error(code);
    } finally { closeSync(existing); }
  }
  syncDirectory(pending);
  unlinkSync(temporary);
  append(dir, { intentId, state: "staged", archivedJsonBytes: encoded.length, archivedJsonSha256: sha(encoded) });
  return hold;
}

export function hasBoundToolOutputHold(origin: DurableRecoveryIdentity, command: DurableRecoveryCoreCommand, inputEventSha256: string | undefined) {
  const hold = command.toolOutputHold, proof = evidence(origin, command, inputEventSha256);
  if (!hold || !proof || typeof hold.intentId !== "string" || !/^[a-f0-9-]{36}$/.test(hold.intentId)) return false;
  return Object.entries(proof.facts).every(([key, value]) => JSON.stringify(hold[key]) === JSON.stringify(value));
}
