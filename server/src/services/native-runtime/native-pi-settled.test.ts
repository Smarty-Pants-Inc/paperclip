import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import { chmod, link, mkdtemp, mkdir, open, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { afterEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { inspectNativePiSettled, type NativePiSettledReceipt, type NativePiSettledExpected } from "./native-pi-settled.js";

const roots: string[] = [];
afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });
const hash = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");
const runner = { execute: async (request: { command: string; args?: string[]; stdin?: string }) => {
  const child = spawn(request.command, request.args, { stdio: ["pipe", "pipe", "pipe"] });
  let stdout = "", stderr = "";
  child.stdout.on("data", data => { stdout += data; }); child.stderr.on("data", data => { stderr += data; });
  child.stdin.end(request.stdin);
  const exitCode = await new Promise<number | null>((resolve, reject) => { child.once("error", reject); child.once("close", resolve); });
  return { exitCode, stdout, stderr, timedOut: false };
} } as unknown as CommandManagedRuntimeRunner;
async function fixture() {
  const root = await mkdtemp(join(tmpdir(), "pi-settled-")); roots.push(root);
  const directory = join(root, "runner"); await mkdir(directory, { mode: 0o700 });
  const expected: NativePiSettledExpected = { piSessionId: "actual-pi-session", runnerInstanceId: "source-runner", runId: "accepted-run",
    turnId: "accepted-turn", normalizedSessionId: "company:agent:issue", remoteCwd: "/workspace" };
  const sessionRoot = join(directory, "pi-sessions", hash(expected.normalizedSessionId));
  await mkdir(sessionRoot, { recursive: true, mode: 0o700 });
  const text = JSON.stringify({ type: "session", id: expected.piSessionId, version: 3, cwd: expected.remoteCwd }) + "\n"
    + JSON.stringify({ type: "message", id: "last-entry", parentId: null, message: { role: "assistant", content: [{ type: "text", text: "settled answer" }] } }) + "\n";
  const trace = join(sessionRoot, "session.jsonl"), receiptPath = join(sessionRoot, "settled.json");
  // Fixture observes E1's fsync ordering. This is not an E1 implementation/integration test.
  const fd = await open(trace, "wx", 0o600); try { await fd.writeFile(text); await fd.sync(); } finally { await fd.close(); }
  const receipt: NativePiSettledReceipt = { schema: "paperclip.pi-settled.v1", piSessionId: expected.piSessionId,
    runnerInstanceId: expected.runnerInstanceId, runId: expected.runId, turnId: expected.turnId,
    sessionBytes: Buffer.byteLength(text), sessionSha256: hash(text), lastEntryId: "last-entry", lastEntryType: "message", at: "2026-11-28T19:41:00.000Z" };
  const saveReceipt = async (value: unknown = receipt) => writeFile(receiptPath, JSON.stringify(value), { mode: 0o600 });
  await saveReceipt();
  await writeFile(join(sessionRoot, "identity.json"), JSON.stringify({ sessionId: expected.piSessionId, model: "provider/model", cwd: expected.remoteCwd }), { mode: 0o600 });
  const inspect = () => inspectNativePiSettled({ runner, runnerDirectory: directory, expected });
  return { directory, sessionRoot, trace, text, receiptPath, receipt, expected, inspect, saveReceipt };
}

describe("exact idle Pi receipt on its carried own disk", () => {
  it("binds exact bytes, actual Pi header/final entry and all accepted owner fields without modifying them", async () => {
    const f = await fixture(); const before = await readFile(f.trace);
    const proof = await f.inspect();
    expect(proof).toEqual({ receipt: f.receipt, receiptSha256: `sha256:${hash(await readFile(f.receiptPath))}`,
      identitySha256: `sha256:${hash(await readFile(join(f.sessionRoot, "identity.json")))}`, sessionSha256: `sha256:${hash(before)}` });
    expect(await readFile(f.trace)).toEqual(before);
    expect(JSON.stringify(proof)).not.toContain("settled answer");
  });
  it("declines a producer-valid optional lastEntryId absence; road (a) requires that binding", async () => {
    const f = await fixture(); const text = f.text.replace('"id":"last-entry",', "");
    const { lastEntryId: _unused, ...withoutId } = f.receipt;
    await writeFile(f.trace, text); await f.saveReceipt({ ...withoutId, sessionBytes: Buffer.byteLength(text), sessionSha256: hash(text) });
    await expect(f.inspect()).rejects.toMatchObject({ reason: "session_entry_mismatch" });
    expect(await readFile(f.trace, "utf8")).toBe(text);
  });
  it.each(["receipt-only", "entry-only"])("never infers an optional lastEntryId from its %s counterpart", async mode => {
    const f = await fixture();
    if (mode === "receipt-only") {
      const text = f.text.replace('"id":"last-entry",', ""); await writeFile(f.trace, text);
      await f.saveReceipt({ ...f.receipt, sessionBytes: Buffer.byteLength(text), sessionSha256: hash(text) });
    } else { const { lastEntryId: _unused, ...withoutId } = f.receipt; await f.saveReceipt(withoutId); }
    await expect(f.inspect()).rejects.toMatchObject({ reason: "session_entry_mismatch" });
  });
  it("requires the producer's lowercase, unprefixed SHA256 field", async () => {
    const f = await fixture(); await f.saveReceipt({ ...f.receipt, sessionSha256: `sha256:${f.receipt.sessionSha256}` });
    await expect(f.inspect()).rejects.toMatchObject({ reason: "receipt_invalid" });
  });
  it.each(["piSessionId", "runnerInstanceId", "runId", "turnId"] as const)("refuses a foreign %s without rewriting the disk", async field => {
    const f = await fixture(); await f.saveReceipt({ ...f.receipt, [field]: "foreign" });
    await expect(f.inspect()).rejects.toMatchObject({ reason: "receipt_identity_mismatch" });
    expect(await readFile(f.trace, "utf8")).toBe(f.text);
  });
  it.each(["environment", "key", "content", "unknown"])("rejects the exact-key schema's forbidden/extra %s", async field => {
    const f = await fixture(); await f.saveReceipt({ ...f.receipt, [field]: "must-not-be-accepted" });
    await expect(f.inspect()).rejects.toMatchObject({ reason: "receipt_invalid" });
  });
  it.each(["missing-runner", "bad-schema", "bad-time", "bad-hash", "fractional-size"])("refuses malformed receipt %s", async mode => {
    const f = await fixture(); const value = { ...f.receipt } as Record<string, unknown>;
    if (mode === "missing-runner") delete value.runnerInstanceId;
    if (mode === "bad-schema") value.schema = "paperclip.pi-settled.v0";
    if (mode === "bad-time") value.at = "not a timestamp";
    if (mode === "bad-hash") value.sessionSha256 = "not a sha";
    if (mode === "fractional-size") value.sessionBytes = 1.5;
    await f.saveReceipt(value); await expect(f.inspect()).rejects.toMatchObject({ reason: "receipt_invalid" });
  });
  it.each(["complete", "partial"])("refuses a newer %s tail even with the identical settled prefix; never trims", async mode => {
    const f = await fixture(); const newer = f.text + (mode === "complete" ? '{"type":"message","id":"newer","message":{"role":"user"}}\n' : '{"type":"message"');
    await writeFile(f.trace, newer, { mode: 0o600 });
    await expect(f.inspect()).rejects.toMatchObject({ reason: "session_size_mismatch" });
    expect(await readFile(f.trace, "utf8")).toBe(newer);
  });
  it("retains every byte and records tail size when an old-turn receipt sits beside a longer journal", async () => {
    const f = await fixture(), tail = '{"type":"message","id":"accepted-later-turn"}\n', newer = f.text + tail;
    await f.saveReceipt({ ...f.receipt, turnId: "older-than-last-accepted-turn" }); await writeFile(f.trace, newer);
    await expect(f.inspect()).rejects.toMatchObject({ reason: "session_size_mismatch", diskTailBytes: Buffer.byteLength(tail) });
    expect(await readFile(f.trace, "utf8")).toBe(newer);
  });
  it("refuses a shorter trace rather than filling it or creating a session", async () => {
    const f = await fixture(); await writeFile(f.trace, f.text.slice(0, -10));
    await expect(f.inspect()).rejects.toMatchObject({ reason: "session_size_mismatch" });
    expect(await readFile(f.trace, "utf8")).toBe(f.text.slice(0, -10));
  });
  it("refuses an equal-sized changed trace", async () => {
    const f = await fixture(); const changed = f.text.replace("settled answer", "altered answer");
    expect(changed.length).toBe(f.text.length); await writeFile(f.trace, changed);
    await expect(f.inspect()).rejects.toMatchObject({ reason: "session_hash_mismatch" });
  });
  it.each(["lastEntryId", "lastEntryType"] as const)("requires the actual %s, not only a matching size/hash", async field => {
    const f = await fixture(); await f.saveReceipt({ ...f.receipt, [field]: "wrong" });
    await expect(f.inspect()).rejects.toMatchObject({ reason: "session_entry_mismatch" });
  });
  it.each(["missing-newline", "invalid-json", "foreign-header", "foreign-cwd", "invalid-utf8"])("refuses hashed-but-invalid JSONL: %s", async mode => {
    const f = await fixture();
    const bytes = mode === "missing-newline" ? Buffer.from(f.text.slice(0, -1))
      : mode === "invalid-json" ? Buffer.from(f.text.replace('"message":{', '"message"!{'))
      : mode === "foreign-header" ? Buffer.from(f.text.replace('"id":"actual-pi-session"', '"id":"foreign-pi-session"'))
      : mode === "foreign-cwd" ? Buffer.from(f.text.replace('"cwd":"/workspace"', '"cwd":"/elsewhere"'))
      : Buffer.concat([Buffer.from(f.text.slice(0, -1)), Buffer.from([255, 10])]);
    await writeFile(f.trace, bytes); await f.saveReceipt({ ...f.receipt, sessionBytes: bytes.length, sessionSha256: hash(bytes) });
    await expect(f.inspect()).rejects.toMatchObject({ reason: mode.startsWith("foreign") ? "session_identity_mismatch" : "session_entry_mismatch" });
    expect(await readFile(f.trace)).toEqual(bytes);
  });
  it("binds the ancillary driver identity, not merely the JSONL header", async () => {
    const f = await fixture(); await writeFile(join(f.sessionRoot, "identity.json"), JSON.stringify({ sessionId: "other", model: "provider/model", cwd: "/workspace" }));
    await expect(f.inspect()).rejects.toMatchObject({ reason: "session_identity_mismatch" });
  });
  it.each(["trace-symlink", "trace-hardlink", "receipt-symlink", "public-trace", "public-directory"])("never reads unsafe files: %s", async mode => {
    const f = await fixture();
    if (mode === "trace-symlink" || mode === "receipt-symlink") {
      const path = mode === "trace-symlink" ? f.trace : f.receiptPath, bytes = await readFile(path);
      await rm(path); await writeFile(path + ".original", bytes, { mode: 0o600 }); await symlink(path + ".original", path);
    } else if (mode === "trace-hardlink") await link(f.trace, f.trace + ".alias");
    else await chmod(mode === "public-trace" ? f.trace : f.sessionRoot, 0o755);
    await expect(f.inspect()).rejects.toMatchObject({ reason: mode.includes("symlink") ? "settled_state_unavailable" : "unsafe_file" });
  });
  it("a timed-out or failed remote probe is unknown, never verified/dead", async () => {
    const f = await fixture();
    for (const result of [{ exitCode: 0, timedOut: true, stdout: "{}" }, { exitCode: 1, timedOut: false, stdout: "{}" }]) {
      await expect(inspectNativePiSettled({ runner: { execute: async () => result } as unknown as CommandManagedRuntimeRunner,
        runnerDirectory: f.directory, expected: f.expected })).rejects.toMatchObject({ reason: "process_unknown" });
    }
  });
});
