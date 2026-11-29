import { createHash, randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { cp, mkdir, mkdtemp, readFile, readdir, rename, rm, stat, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { afterEach, describe, expect, it } from "vitest";
import type { RemoteSettledOwnDiskAuthority } from "./remote-warm-session-recovery.js";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { assertNativePiOwnDiskPublication, commitNativePiSavedCopy, inspectNativePiGone, inspectNativePiOwnDiskAdmission, inspectNativePiOwnDisk,
  prepareNativePiOwnDiskProjection, preserveNativePiForSavedCopy, type NativePiOwnDiskExpected, type NativePiGoneSource } from "./native-pi-own-disk.js";
import { inspectNativePiRecoveryAdmission, nativePiSavedCopyMatchesAccepted, readNativePiSavedCursor,
  NATIVE_PI_CONVERSATION_KEPT, type NativePiVerifiedSavedCopy } from "./native-pi-recovery.js";

const roots: string[] = [];
afterEach(async () => { await Promise.all(roots.splice(0).map(path => rm(path, { recursive: true, force: true }))); });
const hash = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
function localRunner(transform: (script: string, input: { action: string }) => string = script => script): CommandManagedRuntimeRunner {
  return { execute: async (request: { command: string; args: string[]; stdin: string }) => {
    const args = [...request.args]; args[1] = transform(args[1]!, JSON.parse(request.stdin));
    const child = spawn(request.command, args, { stdio: ["pipe", "pipe", "pipe"] }); let stdout = "", stderr = "";
    child.stdout.on("data", data => { stdout += data; }); child.stderr.on("data", data => { stderr += data; }); child.stdin.end(request.stdin);
    const exitCode = await new Promise<number | null>((resolve, reject) => { child.once("error", reject); child.once("close", resolve); });
    return { exitCode, stdout, stderr, timedOut: false };
  } } as unknown as CommandManagedRuntimeRunner;
}
async function fixture() {
  const root = await mkdtemp(join(tmpdir(), "pi-own-disk-")); roots.push(root);
  const cwd = join(root, "workspace"); await mkdir(cwd, { mode: 0o700 });
  const identity = { runnerInstanceId: `runner-${randomUUID()}`, environmentLeaseId: "stable-runner-lease", runId: "accepted-run",
    normalizedSessionId: "same-pi-conversation", turnId: "prp-binding-turn", itemId: "prp-binding-item" };
  const expected: NativePiOwnDiskExpected = { identity, allocationRestartKey: '["2026-11-28T19:41:00.000Z",null]',
    settled: { piSessionId: "actual-pi-session", runnerInstanceId: identity.runnerInstanceId, runId: identity.runId,
      turnId: "accepted-provider-turn", normalizedSessionId: identity.normalizedSessionId, remoteCwd: cwd } };
  const directory = join(cwd, ".paperclip-runtime", "paperclip-runner", "sessions", hash(identity.normalizedSessionId), "runner");
  const sessionRoot = join(directory, "pi-sessions", hash(identity.normalizedSessionId)); await mkdir(sessionRoot, { recursive: true, mode: 0o700 });
  const runnerState = { schema: "paperclip.runner.durable.state.v1", ...identity, lifecycle: "ready", outbox: [], backpressure: false,
    nextSourceSeq: 10, ackedSourceSeq: 9, processedCommands: { done: { status: "completed", commandType: "turn.start", result: {} } },
    pendingTerminalDelivery: null, pendingProviderCleanup: null, recoverableFailure: null };
  const runnerPath = join(directory, "runner-state.json"), runnerBytes = JSON.stringify(runnerState);
  await writeFile(runnerPath, runnerBytes, { mode: 0o600 });
  const provider = { schema: "paperclip.runner.codex-provider-state.v1", config: { provider: "pi_rpc", driver: "pi_rpc" },
    lifecycle: "session_open", threadId: expected.settled.piSessionId, activeProviderTurnId: null,
    ambiguousTurnStartPending: false, completedTurnAuthoritative: true, completedProviderTurnId: expected.settled.turnId,
    pendingEvents: [], queuedEvents: [], toolBridge: { pending: {} }, goal: null };
  const providerPath = join(directory, "codex-provider-state.json"); await writeFile(providerPath, JSON.stringify(provider), { mode: 0o600 });
  const trace = join(sessionRoot, "session.jsonl"), receiptPath = join(sessionRoot, "settled.json");
  const text = JSON.stringify({ type: "session", id: expected.settled.piSessionId, cwd }) + "\n"
    + JSON.stringify({ type: "message", id: "last-entry", message: { role: "assistant", content: "last settled answer" } }) + "\n";
  await writeFile(trace, text, { mode: 0o600 });
  await writeFile(receiptPath, JSON.stringify({ schema: "paperclip.pi-settled.v1", piSessionId: expected.settled.piSessionId,
    runnerInstanceId: identity.runnerInstanceId, runId: identity.runId, turnId: expected.settled.turnId,
    sessionBytes: Buffer.byteLength(text), sessionSha256: hash(text), lastEntryId: "last-entry", lastEntryType: "message", at: "2026-11-28T19:41:00.000Z" }), { mode: 0o600 });
  await writeFile(join(sessionRoot, "identity.json"), JSON.stringify({ sessionId: expected.settled.piSessionId, cwd, model: "provider/model" }), { mode: 0o600 });
  const ledger = join(sessionRoot, "entered-input-ids"); await writeFile(ledger, "entered-comment-1\n", { mode: 0o600 });
  await writeFile(join(sessionRoot, "run-context.sha256"), `${expected.settled.piSessionId}:${hash("context")}`, { mode: 0o600 });
  await writeFile(join(sessionRoot, "task-identifier"), "TASK-1", { mode: 0o600 });
  const home = join(sessionRoot, "pi-home", "agent"); await mkdir(home, { recursive: true, mode: 0o755 });
  const homeFile = join(home, "keep-in-place.txt"); await writeFile(homeFile, "home state stays on its original path", { mode: 0o644 });
  const markerPath = join(directory, "runner-process.identity"), oldBoot = randomUUID();
  const marker = `${randomUUID()}\n2147483647\n2026-11-28T19:41:00.000Z\n${identity.runnerInstanceId}\nlinux:${oldBoot}:123\n`;
  await writeFile(markerPath, marker, { mode: 0o600 });
  const runner = localRunner(), inspect = () => inspectNativePiOwnDisk({ runner, runnerDirectory: directory, expected });
  const target = { runId: "new-run", leaseId: "new-db-lease", providerLeaseId: "same-boat-allocation", claimSha256: `sha256:${hash("claimed current-run owner")}`, controllerStateValueSha256: `sha256:${hash("controller cut")}` };
  return { root, directory, sessionRoot, trace, receiptPath, text, ledger, homeFile, runnerPath, runnerBytes, runnerState,
    provider, providerPath, markerPath, marker, expected, runner, target, inspect };
}

// Keep reason: never-OK trace custody, latest-accepted history and two-writer guards. No installed claim.
async function chooserFixture() {
  const f = await fixture();
  const backupRoot = join(f.root, "verified-copy"); await mkdir(backupRoot, { mode: 0o700 });
  await cp(f.directory, join(backupRoot, "runner"), { recursive: true });
  const backup = { root: backupRoot, bytes: Buffer.byteLength(f.text), manifest: { settledTurn: readNativePiSavedCursor(backupRoot, f.expected.identity.normalizedSessionId) } } as NativePiVerifiedSavedCopy;
  const authority = { kind: "settled_own_disk", identity: f.expected.identity, acceptedResultId: "accepted-result",
    acceptedTurnId: f.expected.settled.turnId, checkpoint: { providerSessionId: f.expected.settled.piSessionId },
    previousExecution: { binding: { runId: f.expected.identity.runId } },
    remote: { remoteCwd: f.expected.settled.remoteCwd, providerLeaseId: f.target.providerLeaseId }, revalidate: async () => {} } as unknown as RemoteSettledOwnDiskAuthority;
  let latest = authority, saved: NativePiVerifiedSavedCopy | null = backup, reads = 0;
  const control = { identity: f.expected.identity, commands: [{ status: "completed" }] };
  const input = { runner: f.runner, runnerDirectory: f.directory, allocationRestartKey: f.expected.allocationRestartKey,
    inspectAuthority: async () => latest, readControlState: () => control,
    findSavedCopy: async (_authority: RemoteSettledOwnDiskAuthority, expected: typeof f.expected.settled, source: NativePiGoneSource) => {
      reads++; return saved && await nativePiSavedCopyMatchesAccepted(saved, expected, source)
        ? { ...saved, ...(!saved.manifest.settledTurn ? { receiptless: true as const } : {}) } : null;
    } };
  return { ...f, backup, authority, input, choose: () => inspectNativePiRecoveryAdmission(input),
    setAuthority: (value: RemoteSettledOwnDiskAuthority) => { latest = value; },
    setSaved: (value: NativePiVerifiedSavedCopy | null) => { saved = value; }, savedReads: () => reads };
}

describe("latest-accepted Pi three-way chooser and kept-disk custody", () => {
  it.each(["equal", "missing-last-entry-id", "old-native-cursor", "unequal-bytes", "unknown-tool", "unknown-carried-tool", "copy-not-suspended"] as const)(
    "legacy receiptless copy needs an accepted native cursor, exact disk equality and settled side effects: %s", async mode => {
      const f = await chooserFixture(), copyRunner = join(f.backup.root, "runner"), copyPi = join(copyRunner, "pi-sessions", hash(f.expected.identity.normalizedSessionId));
      await rm(f.receiptPath); await rm(join(copyPi, "settled.json")); delete f.backup.manifest.settledTurn;
      await writeFile(join(copyRunner, "runner-state.json"), JSON.stringify({ ...f.runnerState, lifecycle: mode === "copy-not-suspended" ? "ready" : "suspended" }));
      if (mode === "old-native-cursor") await writeFile(join(copyRunner, "codex-provider-state.json"), JSON.stringify({ ...f.provider, completedProviderTurnId: "older-provider-turn" }));
      if (mode === "unknown-tool") await writeFile(join(copyRunner, "codex-provider-state.json"), JSON.stringify({ ...f.provider, toolBridge: { pending: { unknown: {} } } }));
      if (mode === "unknown-carried-tool") await writeFile(f.providerPath, JSON.stringify({ ...f.provider, toolBridge: { pending: { unknown: {} } } }));
      if (mode === "missing-last-entry-id") {
        const legacy = f.text.replace(',"id":"last-entry"', ""); await writeFile(f.trace, legacy); await writeFile(join(copyPi, "session.jsonl"), legacy);
      }
      if (mode === "unequal-bytes") await writeFile(f.trace, f.text + '{"type":"message","id":"not-in-copy"}\n');
      const before = await readFile(f.trace);
      if (mode === "equal" || mode === "missing-last-entry-id") {
        const chosen = await f.choose(); expect(chosen.kind).toBe("saved_copy");
        if (chosen.kind !== "saved_copy") throw new Error("wrong recovery road");
        expect(chosen.admission.backup.receiptless).toBe(true); await chosen.admission.verifyPredecessor();
      } else await expect(f.choose()).rejects.toThrow();
      expect(await readFile(f.trace)).toEqual(before); await expect(readFile(f.receiptPath)).rejects.toMatchObject({ code: "ENOENT" });
    });
  it("selects the exact own disk first without consulting a possibly older copy", async () => {
    const f = await chooserFixture(); f.setSaved(null);
    expect((await f.choose()).kind).toBe("own_disk"); expect(f.savedReads()).toBe(0);
    expect(await readFile(f.trace, "utf8")).toBe(f.text);
  });
  it.each(["no-copy", "older-copy", "legacy-copy", "opaque-newer-copy"] as const)(
    "stale receipt plus longer tail never rewinds or restores on %s", async mode => {
      const f = await chooserFixture(), receipt = JSON.parse(await readFile(f.receiptPath, "utf8"));
      await writeFile(f.receiptPath, JSON.stringify({ ...receipt, turnId: "one-turn-behind" }));
      const tail = '{"type":"message","id":"newer-entry"}\n'; await writeFile(f.trace, f.text + tail);
      const before = await readFile(f.trace), inode = (await stat(f.trace)).ino;
      f.setSaved(mode === "no-copy" ? null : { ...f.backup, manifest: { ...f.backup.manifest,
        settledTurn: mode === "legacy-copy" ? undefined : { runId: receipt.runId,
          turnId: mode === "opaque-newer-copy" ? "zzzz-opaque-uuid-is-not-an-order" : "one-turn-behind" } } });
      const error = await f.choose().then(() => null, error => error);
      expect(error).toMatchObject({ code: "native_pi_newest_copy_unreachable", diskTailBytes: Buffer.byteLength(tail) });
      expect(error.message).toContain(NATIVE_PI_CONVERSATION_KEPT);
      expect(await readFile(f.trace)).toEqual(before); expect((await stat(f.trace)).ino).toBe(inode);
      expect(await readFile(f.runnerPath, "utf8")).toBe(f.runnerBytes);
      expect((await readdir(join(f.directory, ".."))).some(name => name.startsWith(".pi-kept-"))).toBe(false);
      expect(await readFile(join(f.backup.root, "runner", "pi-sessions", hash(f.expected.identity.normalizedSessionId), "session.jsonl"), "utf8")).toBe(f.text);
    });
  it.each(["missing", "absent-entry-id", "stale-with-tail"] as const)("selects a real latest-turn copy after %s, without writing during admission", async mode => {
    const f = await chooserFixture(), receipt = JSON.parse(await readFile(f.receiptPath, "utf8"));
    if (mode === "missing") await rm(f.receiptPath);
    else if (mode === "absent-entry-id") { delete receipt.lastEntryId; await writeFile(f.receiptPath, JSON.stringify(receipt)); }
    else { await writeFile(f.receiptPath, JSON.stringify({ ...receipt, turnId: "old-turn" })); await writeFile(f.trace, f.text + '{"type":"message"'); }
    const before = await readFile(f.trace), inode = (await stat(f.trace)).ino;
    const selected = await f.choose(); expect(selected.kind).toBe("saved_copy");
    if (selected.kind === "saved_copy") await selected.admission.verifyPredecessor();
    expect(await readFile(f.trace)).toEqual(before); expect((await stat(f.trace)).ino).toBe(inode);
    expect(await readFile(f.runnerPath, "utf8")).toBe(f.runnerBytes);
  });
  it.each(["cursor-forgery", "longer-copy", "missing-copy-entry-id", "hash-mismatch"] as const)("does not trust a matching manifest cursor alone: %s", async mode => {
    const f = await chooserFixture(), root = join(f.backup.root, "runner", "pi-sessions", hash(f.expected.identity.normalizedSessionId));
    const receipt = JSON.parse(await readFile(join(root, "settled.json"), "utf8"));
    if (mode === "longer-copy") await writeFile(join(root, "session.jsonl"), f.text + '{"type":"message","id":"extra"}\n');
    else {
      if (mode === "cursor-forgery") receipt.turnId = "old-turn";
      if (mode === "missing-copy-entry-id") delete receipt.lastEntryId;
      if (mode === "hash-mismatch") receipt.sessionSha256 = "0".repeat(64);
      await writeFile(join(root, "settled.json"), JSON.stringify(receipt));
    }
    expect(await nativePiSavedCopyMatchesAccepted(f.backup, f.expected.settled)).toBe(false);
  });
  it("retains all carried trace bytes and their inode beside the fresh copy; pending and lost intents fence re-entry", async () => {
    const f = await chooserFixture(); await writeFile(f.trace, f.text + '{"type":"message"');
    const before = await readFile(f.trace), inode = (await stat(f.trace)).ino;
    const selected = await f.choose(); expect(selected.kind).toBe("saved_copy");
    if (selected.kind !== "saved_copy") throw new Error("latest-turn copy not selected");
    const copy = { attemptId: randomUUID(), backupSha256: `sha256:${hash(JSON.stringify(f.backup.manifest))}`, source: selected.admission.source };
    const remote = { runner: f.runner, runnerDirectory: f.directory, expected: f.expected, copy };
    await preserveNativePiForSavedCopy(remote);
    const kept = join(f.directory, "..", `.pi-kept-${copy.attemptId}`, "runner", "pi-sessions", hash(f.expected.identity.normalizedSessionId), "session.jsonl");
    expect(await readFile(kept)).toEqual(before); expect((await stat(kept)).ino).toBe(inode);
    await expect(assertNativePiOwnDiskPublication(remote)).rejects.toMatchObject({ reason: "restore_interrupted" });
    await expect(f.choose()).rejects.toMatchObject({ reason: "restore_interrupted" });
    await cp(join(f.backup.root, "runner"), f.directory, { recursive: true });
    await commitNativePiSavedCopy(remote); await assertNativePiOwnDiskPublication(remote);
    expect(await readFile(f.trace, "utf8")).toBe(f.text);
    expect(await readFile(kept)).toEqual(before); expect((await stat(kept)).ino).toBe(inode);
    await rm(join(f.directory, "..", ".pi-saved-copy-restore.json"));
    await expect(assertNativePiOwnDiskPublication(remote)).rejects.toMatchObject({ reason: "restore_interrupted" });
  });
  it("a killed preservation leaves an inspectable whole disk and no admissible new Runner", async () => {
    const f = await chooserFixture(); await writeFile(f.trace, f.text + '{"type":"message"');
    const source = await inspectNativePiGone({ runner: f.runner, runnerDirectory: f.directory, expected: f.expected });
    const copy = { attemptId: randomUUID(), backupSha256: `sha256:${hash("fixture backup")}`, source };
    const runner = localRunner((script, input) => input.action === "preserve_copy"
      ? script.replace("fs.renameSync(directory, keptRunner);", 'fs.renameSync(directory, keptRunner); process.kill(process.pid, "SIGKILL");') : script);
    await expect(preserveNativePiForSavedCopy({ runner, runnerDirectory: f.directory, expected: f.expected, copy })).rejects.toMatchObject({ reason: "process_unknown" });
    const kept = join(f.directory, "..", `.pi-kept-${copy.attemptId}`, "runner", "pi-sessions", hash(f.expected.identity.normalizedSessionId), "session.jsonl");
    expect(await readFile(kept, "utf8")).toBe(f.text + '{"type":"message"');
    await expect(assertNativePiOwnDiskPublication({ runner: f.runner, runnerDirectory: f.directory })).rejects.toMatchObject({ reason: "restore_interrupted" });
  });
  it("unknown process evidence never consults a copy or writes anything", async () => {
    const f = await chooserFixture(); await writeFile(f.trace, f.text + '{"type":"message"');
    await writeFile(f.markerPath, f.marker.replace("2147483647", String(process.pid)));
    await expect(f.choose()).rejects.toMatchObject({ reason: "process_unknown" });
    expect(f.savedReads()).toBe(0); expect(await readFile(f.trace, "utf8")).toBe(f.text + '{"type":"message"');
  });
  it("revalidates the accepted cursor and controller cut before preserving for copy", async () => {
    const f = await chooserFixture(); await rm(f.receiptPath);
    const selected = await f.choose(); if (selected.kind !== "saved_copy") throw new Error("copy not selected");
    f.setAuthority({ ...f.authority, acceptedTurnId: "a-later-accepted-turn" });
    await expect(selected.admission.verifyPredecessor()).rejects.toMatchObject({ reason: "evidence_changed" });
    expect(await readFile(f.trace, "utf8")).toBe(f.text);
  });
});

describe("metadata-only, checked new-boot Pi own-disk projection", () => {
  it("reads positively dead settled evidence, publishes only derived control, and retains original state/trace/input/home bytes", async () => {
    const f = await fixture(); const source = await f.inspect();
    await assertNativePiOwnDiskPublication({ runner: f.runner, runnerDirectory: f.directory });
    const paths = [f.trace, f.ledger, f.homeFile]; const before = await Promise.all(paths.map(async path => ({ bytes: await readFile(path), ino: (await stat(path)).ino })));
    const oldRunnerInode = (await stat(f.runnerPath)).ino;
    let checks = 0;
    const cut = await prepareNativePiOwnDiskProjection({ runner: f.runner, runnerDirectory: f.directory, expected: f.expected,
      source, target: f.target, revalidateAuthority: async () => { checks++; } });
    expect(checks).toBe(4);
    await assertNativePiOwnDiskPublication({ runner: f.runner, runnerDirectory: f.directory, allowedProjection: cut.proof });
    await expect(assertNativePiOwnDiskPublication({ runner: f.runner, runnerDirectory: f.directory })).rejects.toMatchObject({ reason: "projection_mismatch" });
    const projected = JSON.parse(await readFile(f.runnerPath, "utf8"));
    expect(projected).toEqual({ ...f.runnerState, lifecycle: "suspended", settledOwnDiskProjection: cut.proof });
    const originalPath = join(f.directory, `.pi-own-disk-stage-${cut.proof.attemptId}`, "original-runner-state.json");
    expect(await readFile(originalPath, "utf8")).toBe(f.runnerBytes); expect((await stat(originalPath)).ino).toBe(oldRunnerInode);
    for (const [index, path] of paths.entries()) { expect(await readFile(path)).toEqual(before[index]!.bytes); expect((await stat(path)).ino).toBe(before[index]!.ino); }
    expect(JSON.stringify(source)).not.toContain("last settled answer");
    await cut.revalidate();
    // The standard PRP archive is allowed to move the derived control file; history remains in place.
    const epoch = join(f.directory, "test-epoch"); await mkdir(epoch, { mode: 0o700 });
    await rename(f.runnerPath, join(epoch, "runner-state.json")); await cut.revalidate();
    await assertNativePiOwnDiskPublication({ runner: f.runner, runnerDirectory: f.directory, allowedProjection: cut.proof });
    await expect(assertNativePiOwnDiskPublication({ runner: f.runner, runnerDirectory: f.directory })).rejects.toMatchObject({ reason: "restore_interrupted" });
  }, 30_000);
  it("never treats a projected Runner whose intent was lost as ordinary suspended authority", async () => {
    const f = await fixture(), source = await f.inspect();
    const cut = await prepareNativePiOwnDiskProjection({ runner: f.runner, runnerDirectory: f.directory, expected: f.expected,
      source, target: f.target, revalidateAuthority: async () => {} });
    await rm(join(f.directory, "..", ".pi-own-disk-relaunch.json"));
    for (const allowedProjection of [undefined, cut.proof]) await expect(assertNativePiOwnDiskPublication({
      runner: f.runner, runnerDirectory: f.directory, allowedProjection,
    })).rejects.toMatchObject({ reason: "projection_mismatch" });
    expect(await readFile(f.trace, "utf8")).toBe(f.text); expect(await readFile(f.ledger, "utf8")).toBe("entered-comment-1\n");
  });
  it.each(["same-cut", "changed-control", "changed-checkpoint"])("read-only predecessor capability pins authority/control/source before a claim: %s", async mode => {
    const f = await fixture();
    // This is the glue's snapshot-fence guard. Real DB authority rows are covered by native-controller-recovery.integration.test.
    let control: Record<string, unknown> = { identity: f.expected.identity, commands: [{ status: "completed" }] };
    const authority = { kind: "settled_own_disk", identity: { ...f.expected.identity },
      acceptedResultId: "accepted-result", acceptedTurnId: f.expected.settled.turnId,
      checkpoint: { providerSessionId: f.expected.settled.piSessionId }, previousExecution: { binding: { runId: f.expected.identity.runId } },
      remote: { remoteCwd: f.expected.settled.remoteCwd, providerLeaseId: f.target.providerLeaseId } } as unknown as RemoteSettledOwnDiskAuthority;
    let latest = authority;
    const candidate = await inspectNativePiOwnDiskAdmission({ runner: f.runner, runnerDirectory: f.directory,
      allocationRestartKey: f.expected.allocationRestartKey, inspectAuthority: async () => latest, readControlState: () => control });
    if (mode === "changed-control") control = { ...control, commands: [{ status: "pending" }] };
    if (mode === "changed-checkpoint") latest = { ...authority, checkpoint: { ...authority.checkpoint, providerSessionId: "another-pi-session" } };
    if (mode === "same-cut") await candidate.verifyPredecessor();
    else await expect(candidate.verifyPredecessor()).rejects.toMatchObject({ reason: "evidence_changed" });
    expect(await readFile(f.runnerPath, "utf8")).toBe(f.runnerBytes); expect(await readFile(f.trace, "utf8")).toBe(f.text);
  });
  it.each(["pending-command", "unacked-event", "active-provider", "pending-tool", "newer-provider-turn", "active-goal"])("never projects unsettled state: %s", async mode => {
    const f = await fixture();
    if (mode === "pending-command") await writeFile(f.runnerPath, JSON.stringify({ ...f.runnerState, processedCommands: { uncertain: { status: "indeterminate" } } }));
    if (mode === "unacked-event") await writeFile(f.runnerPath, JSON.stringify({ ...f.runnerState, ackedSourceSeq: 1 }));
    if (mode === "active-provider") await writeFile(f.providerPath, JSON.stringify({ ...f.provider, activeProviderTurnId: "newer" }));
    if (mode === "pending-tool") await writeFile(f.providerPath, JSON.stringify({ ...f.provider, toolBridge: { pending: { tool: {} } } }));
    if (mode === "newer-provider-turn") await writeFile(f.providerPath, JSON.stringify({ ...f.provider, completedProviderTurnId: "newer" }));
    if (mode === "active-goal") await writeFile(f.providerPath, JSON.stringify({ ...f.provider, goal: { status: "active", workingNow: true } }));
    const before = await readFile(f.runnerPath);
    await expect(f.inspect()).rejects.toMatchObject({ reason: mode === "pending-command" || mode === "unacked-event" ? "runner_unsettled" : "provider_unsettled" });
    expect(await readFile(f.runnerPath)).toEqual(before); expect(await readFile(f.trace, "utf8")).toBe(f.text);
  });
  it.each(["missing-receipt", "newer-complete", "newer-partial"])("is an ineligible candidate, never a truncated/relaunched file: %s", async mode => {
    const f = await fixture();
    if (mode === "missing-receipt") await rm(f.receiptPath);
    else await writeFile(f.trace, f.text + (mode === "newer-complete" ? '{"type":"message","id":"new"}\n' : '{"type":"message"'));
    const before = await readFile(f.trace);
    await expect(f.inspect()).rejects.toMatchObject({ reason: mode === "missing-receipt" ? "settled_state_unavailable" : "session_size_mismatch" });
    expect(await readFile(f.trace)).toEqual(before); expect(await readFile(f.runnerPath, "utf8")).toBe(f.runnerBytes);
  });
  it("a changed/reused PID generation is unknown, never a dead owner", async () => {
    const f = await fixture(); await writeFile(f.markerPath, f.marker.replace("2147483647", String(process.pid)));
    await expect(f.inspect()).rejects.toMatchObject({ reason: "process_unknown" });
  });
  it("a missing marker or an unchanged boot supplies no new-machine authority", async () => {
    const f = await fixture(); await rm(f.markerPath);
    await expect(f.inspect()).rejects.toMatchObject({ reason: "settled_state_unavailable" });
    const boot = (await readFile("/proc/sys/kernel/random/boot_id", "utf8")).trim();
    await writeFile(f.markerPath, f.marker.replace(/linux:[a-f0-9-]+:/u, `linux:${boot}:`), { mode: 0o600 });
    await expect(f.inspect()).rejects.toMatchObject({ reason: "allocation_not_restarted" });
  });
  it("refuses an alive same-session process even if the old marker's PID is gone", async () => {
    const f = await fixture();
    const child = spawn(process.execPath, ["-e", "setInterval(() => {}, 60000)", "--", "--runner-id", f.expected.identity.runnerInstanceId], { stdio: "ignore" });
    await new Promise<void>((resolve, reject) => { child.once("spawn", resolve); child.once("error", reject); });
    try { await expect(f.inspect()).rejects.toMatchObject({ reason: "process_alive" }); }
    finally { const stopped = new Promise(resolve => child.once("close", resolve)); child.kill("SIGKILL"); await stopped; }
  });
  it("rechecks current authority after staging; a second owner gets no publication", async () => {
    const f = await fixture(), source = await f.inspect(); let calls = 0;
    await expect(prepareNativePiOwnDiskProjection({ runner: f.runner, runnerDirectory: f.directory, expected: f.expected, source,
      target: f.target, revalidateAuthority: async () => { if (++calls === 2) throw new Error("owner_changed"); } })).rejects.toThrow("owner_changed");
    expect(await readFile(f.runnerPath, "utf8")).toBe(f.runnerBytes);
    await expect(f.inspect()).rejects.toMatchObject({ reason: "restore_interrupted" });
    expect(await readFile(f.trace, "utf8")).toBe(f.text);
  });
  it("a tail appearing after the first proof never publishes or trims", async () => {
    const f = await fixture(), source = await f.inspect(); let calls = 0; const newer = f.text + '{"type":"message"';
    await expect(prepareNativePiOwnDiskProjection({ runner: f.runner, runnerDirectory: f.directory, expected: f.expected, source,
      target: f.target, revalidateAuthority: async () => { if (++calls === 2) await writeFile(f.trace, newer); } })).rejects.toMatchObject({ reason: "session_size_mismatch" });
    expect(await readFile(f.runnerPath, "utf8")).toBe(f.runnerBytes); expect(await readFile(f.trace, "utf8")).toBe(newer);
  });
  it("revalidates the entered-ID/context/task ledger before publication without copying it", async () => {
    const f = await fixture(), source = await f.inspect(); let calls = 0;
    await expect(prepareNativePiOwnDiskProjection({ runner: f.runner, runnerDirectory: f.directory, expected: f.expected, source,
      target: f.target, revalidateAuthority: async () => { if (++calls === 2) await writeFile(f.ledger, "entered-comment-1\nnewer-input\n"); } })).rejects.toMatchObject({ reason: "evidence_changed" });
    expect(await readFile(f.runnerPath, "utf8")).toBe(f.runnerBytes);
    expect(await readFile(f.ledger, "utf8")).toBe("entered-comment-1\nnewer-input\n");
  });
  it("retains original bytes and a pending marker when the publisher is killed in the two-rename gap", async () => {
    const f = await fixture(), source = await f.inspect();
    const killed = localRunner((script, input) => input.action === "publish" ? script.replace("fs.renameSync(canonicalPath, originalPath);",
      'fs.renameSync(canonicalPath, originalPath); process.kill(process.pid, "SIGKILL");') : script);
    await expect(prepareNativePiOwnDiskProjection({ runner: killed, runnerDirectory: f.directory, expected: f.expected, source,
      target: f.target, revalidateAuthority: async () => {} })).rejects.toMatchObject({ reason: "process_unknown" });
    const stage = (await readdir(f.directory)).find(name => name.startsWith(".pi-own-disk-stage-"))!;
    expect(await readFile(join(f.directory, stage, "original-runner-state.json"), "utf8")).toBe(f.runnerBytes);
    await expect(f.inspect()).rejects.toMatchObject({ reason: "restore_interrupted" });
    await expect(assertNativePiOwnDiskPublication({ runner: f.runner, runnerDirectory: f.directory })).rejects.toMatchObject({ reason: "restore_interrupted" });
    expect(await readFile(f.trace, "utf8")).toBe(f.text); expect(await readFile(f.ledger, "utf8")).toBe("entered-comment-1\n");
  }, 30_000);
  it("a timed-out transport is unknown, without any filesystem write", async () => {
    const f = await fixture();
    await expect(inspectNativePiOwnDisk({ runner: { execute: async () => ({ exitCode: 0, timedOut: true, stdout: "{}" }) } as unknown as CommandManagedRuntimeRunner,
      runnerDirectory: f.directory, expected: f.expected })).rejects.toMatchObject({ reason: "process_unknown" });
    expect(await readFile(f.runnerPath, "utf8")).toBe(f.runnerBytes);
  });
});
