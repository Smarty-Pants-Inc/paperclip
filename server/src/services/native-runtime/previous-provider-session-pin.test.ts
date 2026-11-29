// Keep reason: N1/N3 exact saved-byte custody, N4 owner policy and cross-task/agent isolation.
import { createHash, randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeHarnessBackupManifest, readPreviousProviderSessionSource, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { buildPreviousProviderSessionHandoff, capturePreviousProviderSession } from "./previous-provider-session.js";
import { publishNativeHarnessBackup } from "./native-harness-backup-publication.js";
import { createNativeSessionHandoffLoader } from "./native-session-handoff.js";
// Lazy supplemental APIs keep the a-j RED runnable on the unmodified base.
async function pinApis() {
  const pinModule = "./previous-provider-session-pin.ts", saveModule = "./previous-provider-session-save.ts";
  return { ...await import(/* @vite-ignore */ pinModule), ...await import(/* @vite-ignore */ saveModule) };
}
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";

const hash = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");
const savedAt = "2026-11-28T23:00:00.000Z";
function transcript(providerId: string, text = "PINNED_OLD_UNRESOLVED") {
  return Buffer.from([
    { type: "session", version: 3, id: providerId, timestamp: savedAt },
    { type: "message", id: "u", parentId: null, timestamp: savedAt, message: { role: "user", content: text } },
    { type: "message", id: "a", parentId: "u", timestamp: savedAt, message: { role: "assistant", content: "Still owed; reconcile before taking action." } },
  ].map(value => JSON.stringify(value)).join("\n") + "\n");
}

describe("pinned save required cells", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>, home: string;
  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "handover-pin-cells-"));
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(home, "state"));
    vi.stubEnv("PAPERCLIP_TRANSCRIPT_NO_COPY_USER_IDS", "pin-no-copy-owner");
    database = await startEmbeddedPostgresTestDatabase("handover-pin-cells-"); db = createDb(database.connectionString);
  }, 120_000);
  afterAll(async () => { await database?.cleanup(); vi.unstubAllEnvs(); await rm(home, { recursive: true, force: true }); });
  async function row(input: { noCopies?: boolean; companyId?: string; agentId?: string; issueId?: string; marker?: string; person?: string; chat?: boolean; skipSave?: boolean; saveProvider?: string; ownWorkPin?: boolean; deferCapture?: boolean } = {}) {
    const companyId = input.companyId ?? randomUUID(), agentId = input.agentId ?? randomUUID(), issueId = input.issueId ?? randomUUID(), oldRunId = randomUUID(), runId = randomUUID();
    const normalized = randomUUID(), runnerInstanceId = randomUUID(), providerId = `previous-${randomUUID()}`, person = input.person ?? `owner-${randomUUID()}`;
    await db.insert(companies).values({ id: companyId, name: "Pin cells", issuePrefix: `PIN${randomUUID().slice(0, 8)}` }).onConflictDoNothing();
    await db.insert(agents).values({ id: agentId, companyId, name: "Pin owner", adapterType: "paperclip_runner",
      adapterConfig: input.noCopies ? { env: { LANGFUSE_TRACING_ENABLED: "false" } } : {} }).onConflictDoNothing();
    await db.insert(issues).values({ id: issueId, companyId, title: "Pin task", assigneeAgentId: agentId, responsibleUserId: person,
      ...(input.chat === false ? {} : { conversationAgentId: agentId, conversationUserId: person, conversationState: "active", conversationSessionGeneration: 1 }), status: "in_progress" })
      .onConflictDoUpdate({ target: issues.id, set: { assigneeAgentId: agentId, conversationAgentId: input.chat === false ? null : agentId } });
    const execution = buildNativeExecutionInput({ companyId, agentId, runId: oldRunId, normalizedSessionId: normalized, provider: "pi_rpc",
      issue: { id: issueId, identifier: "PIN-1", title: "Pin task", description: null, workMode: "standard" }, taskPrompt: "Current authorized request",
      workspace: { id: randomUUID(), cwd: home, repoUrl: null, repoRef: null, branchName: null }, runtimeContext: nativeRuntimeContextFixture(),
      completionContract: { id: randomUUID(), sha256: "a".repeat(64), schemaVersion: "paperclip.run-result.v1", contract: { revision: "1", objective: "Pin task", criteria: [{ id: "objective", requirement: "Pin task" }] } } });
    await db.insert(heartbeatRuns).values({ id: oldRunId, companyId, agentId, nativeIssueId: issueId, nativeSessionId: normalized, runnerInstanceId,
      runtimeMode: "native", status: "succeeded", responsibleUserId: person, sessionIdAfter: providerId, createdAt: new Date("2026-11-28T22:00:00Z"), finishedAt: new Date(savedAt),
      contextSnapshot: { issueId, conversationSessionGeneration: 1, executionPolicy: { trustPreset: "standard" } }, runnerProfileJson: { nativeExecutionInput: execution } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, responsibleUserId: person, status: "running" });
    const root = scopedRunnerdStateRoot(execution), relative = join("runner", "pi-sessions", hash(normalized), "session.jsonl"), original = transcript(providerId, input.marker);
    async function save(text: string, namedProvider = providerId, pendingName = `pending-${randomUUID()}`) {
      const pending = join(root, "failover-backups", pendingName);
      await mkdir(dirname(join(pending, relative)), { recursive: true, mode: 0o700 });
      await writeFile(join(pending, relative), transcript(namedProvider, text), { mode: 0o600 });
      const manifest = buildNativeHarnessBackupManifest({ backupRoot: pending, execution, runnerInstanceId,
        providerSessionIdentity: { providerSessionId: namedProvider }, sourceProviderLeaseId: "pin-fixture", completedAt: savedAt });
      if (input.ownWorkPin) manifest.settledTurn = { runId, providerSessionId: namedProvider, turnId: "impossible-own-turn", leafId: "a", completedAt: savedAt } as never;
      await writeFile(join(pending, "manifest.json"), JSON.stringify(manifest), { mode: 0o600 });
      await publishNativeHarnessBackup({ db, companyId, scopeDigest: hash(normalized), backupRoot: join(root, "failover-backups"), pendingRoot: pending });
    }
    if (!input.skipSave) await save(input.marker ?? "PINNED_OLD_UNRESOLVED", input.saveProvider);
    const capture = () => capturePreviousProviderSession({ db, companyId, issueId, agentId, currentRunId: runId, before: new Date(), preferredRunId: oldRunId });
    const descriptor = input.deferCapture ? null! : (await capture())!;
    const currentExecution = { ...execution, binding: { ...execution.binding, runId }, session: { ...execution.session, normalizedSessionId: randomUUID() } };
    const read = (source = descriptor) => readPreviousProviderSessionSource({ db, source, execution: currentExecution });
    const storage = createStorageService(createLocalDiskStorageProvider(join(home, "storage")));
    const packet = (source = descriptor) => buildPreviousProviderSessionHandoff({ db, handoff: { descriptor: source, runId, reason: "person_retry", storage },
      maxBytes: 48_000, reader: read });
    const stored = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    return { companyId, agentId, issueId, oldRunId, runId, providerId, person, original, root, relative, save, capture, descriptor, read, packet, stored, execution };
  }
  it("(a) pre-marker restore and publish cannot change the delivered pinned bytes", async () => {
    const r = await row();
    // Restore writes the LIVE home, never the save inode; publication then rotates/deletes G.
    await mkdir(dirname(join(r.root, r.relative)), { recursive: true });
    await writeFile(join(r.root, r.relative), transcript(r.providerId, "OLDER_RESTORED_BOX"));
    await r.save("OLDER_RESTORED_BOX");
    expect((await r.read())?.bytes).toEqual(r.original);
    expect(await r.packet()).toContain("PINNED_OLD_UNRESOLVED");
    expect(await r.packet()).not.toContain("OLDER_RESTORED_BOX");
  });
  it("(b) second preparation and reconstructed post-restart descriptor never recapture", async () => {
    const r = await row();
    await r.save("NEW_SAVE_AFTER_FIRST_PREPARATION");
    const second = (await r.capture())!;
    expect((await r.read(second))?.bytes).toEqual(r.original);
    // An independent Node process has no provider/descriptor/pin closure from
    // this one. It reconnects to the database, restores FIRST, and reads only
    // that receipt even though current was published again.
    const script = `
      import { createHash } from "node:crypto";
      import { createDb } from "./packages/db/src/index.ts";
      import { capturePreviousProviderSession } from "./server/src/services/native-runtime/previous-provider-session.ts";
      import { readPinnedPreviousProviderSession } from "./server/src/services/native-runtime/previous-provider-session-save.ts";
      const db = createDb(process.env.PIN_TEST_DB);
      const source = await capturePreviousProviderSession({ db, ...JSON.parse(process.env.PIN_TEST_SCOPE), before: new Date() });
      const found = source && await readPinnedPreviousProviderSession({ db, source });
      const result = found ? createHash("sha256").update(found.bytes).digest("hex") : "unavailable";
      console.log("PIN_RESTART_RESULT=" + result); process.exit(found ? 0 : 1);
    `;
    const output = execFileSync(process.execPath, ["--import", "./server/node_modules/tsx/dist/loader.mjs", "--input-type=module", "-e", script], {
      cwd: fileURLToPath(new URL("../../../../", import.meta.url)), timeout: 30_000, encoding: "utf8",
      env: { ...process.env, PIN_TEST_DB: database.connectionString, PIN_TEST_SCOPE: JSON.stringify({ companyId: r.companyId, agentId: r.agentId,
        issueId: r.issueId, currentRunId: r.runId, preferredRunId: r.oldRunId }) },
    });
    expect(output).toContain(`PIN_RESTART_RESULT=${hash(r.original)}`);
    expect(JSON.stringify((await r.stored()).runnerProfileJson)).not.toContain("PINNED_OLD_UNRESOLVED");
  }, 60_000);
  it("(c) crash with a pending first-capture receipt never recaptures or delivers", async () => {
    const r = await row({ deferCapture: true });
    // Fail the REAL final receipt update, after the link exists. The pending
    // descriptor is durable but no sha/time/turn promise ever committed.
    await db.execute(sql`create function pin_crash_before_receipt() returns trigger language plpgsql as $$
      begin
        if NEW.id::text = TG_ARGV[0] and NEW.runner_profile_json#>>'{previousProviderSessionPin,status}' = 'pinned' then
          raise exception 'simulated_crash_before_pin_receipt';
        end if;
        return NEW;
      end; $$`);
    try {
      await db.execute(sql.raw(`create trigger pin_crash_before_receipt_trigger before update on heartbeat_runs
        for each row execute function pin_crash_before_receipt('${r.runId}')`));
      await expect(r.capture()).rejects.toThrow();
      const pending = (await r.stored()).runnerProfileJson?.previousProviderSessionPin as Record<string, unknown>;
      expect(pending).toMatchObject({ status: "capturing" }); expect(pending.sha256).toBeUndefined();
      expect((await stat(join(r.root, "failover-backups", "current", r.relative))).nlink).toBe(2);
    } finally {
      await db.execute(sql`drop trigger if exists pin_crash_before_receipt_trigger on heartbeat_runs`);
      await db.execute(sql`drop function pin_crash_before_receipt()`);
    }
    await r.save("POST_CRASH_CURRENT");
    const resumed = (await r.capture())!;
    expect(await r.read(resumed)).toBeNull();
    expect(await r.packet(resumed)).toContain("No previous transcript was supplied");
  });
  it.each([
    { label: "flag", noCopies: true },
    { label: "user", person: "pin-no-copy-owner" },
  ])("(e) $label no-copy owner has neither pin nor carrier", async input => {
    const r = await row(input);
    expect(await r.read()).toBeNull();
    const pin = (await r.stored()).runnerProfileJson?.previousProviderSessionPin as Record<string, unknown>;
    expect(pin).toMatchObject({ status: "unavailable", refusalCode: "previous_session_owner_forbids_copies" });
    expect(pin.sha256).toBeUndefined(); expect(pin.location).toBeUndefined();
    expect((await stat(join(r.root, "failover-backups", "current", r.relative))).nlink).toBe(1);
    expect(await r.packet()).toContain("previous_session_owner_forbids_copies");
    const fullPacket = await createNativeSessionHandoffLoader({ db, companyId: r.companyId, issueId: r.issueId, agentId: r.agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "person_retry" } })(48_000, r.read);
    expect(fullPacket).toContain("previous_session_owner_forbids_copies");
    expect(fullPacket).not.toContain("PINNED_OLD_UNRESOLVED");
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
  });
  it("(e control) an unlisted agent without the flag pins and delivers", async () => {
    const listed = await row({ person: "pin-no-copy-owner" });
    const r = await row({ companyId: listed.companyId });
    expect((await r.read())?.bytes).toEqual(r.original);
    expect(await r.packet()).toContain(`as of ${savedAt}, 1 saved visible turns`);
  });
  it("(f) positive own-provider contribution refuses and records a never-OK alarm", async () => {
    const r = await row({ ownWorkPin: true });
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeSessionId: r.descriptor.normalizedSessionId, sessionIdAfter: r.providerId,
      runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify({ nativeExecutionInput: { ...r.execution, binding: { ...r.execution.binding, runId: r.runId } } })}::jsonb` }).where(eq(heartbeatRuns.id, r.runId));
    expect(await r.packet()).toContain("previous_session_pinned_own_work_never_ok");
    expect((await r.stored()).resultJson).toMatchObject({ previousProviderSessionChecks: { neverOk: true } });
    await r.packet(); // repeated preparation must not multiply the alarm
    const alarms = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, r.runId), eq(heartbeatRunEvents.eventType, "native.previous_session_pin.never_ok")));
    expect(alarms).toHaveLength(1); expect(alarms[0]!.level).toBe("error");
    expect(JSON.stringify(alarms)).not.toContain("PINNED_OLD_UNRESOLVED");
  });
  it("(g) two ordinary next saves cannot delete the linked inode", async () => {
    const r = await row();
    const old = await stat(join(r.root, "failover-backups", "current", r.relative));
    await r.save("NEXT_SAVE"); await r.save("NEXT_NEXT_SAVE");
    expect((await r.read())?.bytes).toEqual(r.original);
    expect(old.nlink).toBeGreaterThan(1);
  });
  it.each(["other-agent", "other-task"] as const)("(i) exact identity rejects %s binding", async kind => {
    const first = await row({ chat: false, marker: "FOREIGN_SCOPE_PRIVATE" });
    const r = await row({ chat: false, companyId: first.companyId, person: first.person,
      ...(kind === "other-agent" ? { issueId: first.issueId } : { agentId: first.agentId }) });
    // TWO real sources/files in one company: another agent on the same task,
    // or this same agent on another task. Neither canonical foreign receipt nor
    // a mixed descriptor may use the asker's correct pin as a confused deputy.
    expect(await r.read(first.descriptor)).toBeNull();
    expect((await r.packet(first.descriptor)) ?? "").not.toContain("FOREIGN_SCOPE_PRIVATE");
    const mixed = { ...r.descriptor, ...(kind === "other-agent" ? { agentId: first.agentId } : { issueId: first.issueId }) };
    expect(await r.read(mixed)).toBeNull();
    expect((await r.read())?.bytes).toEqual(r.original);
    expect(await r.packet()).not.toContain("FOREIGN_SCOPE_PRIVATE");
  });
  it("(j) newer person's comment ids are labels only, never removed or consumed", async () => {
    const r = await row(), commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId: r.companyId, issueId: r.issueId, authorUserId: r.person,
      body: "STILL_OWED_CURRENT_PERSON_INPUT", createdAt: new Date("2026-11-28T23:00:01Z") });
    const before = (await r.stored()).contextSnapshot;
    expect(await r.packet()).toContain(commentId);
    expect(await db.select().from(issueComments).where(eq(issueComments.id, commentId))).toHaveLength(1);
    expect((await r.stored()).contextSnapshot).toEqual(before);
  });
  it.each(["absent", "foreign-provider"] as const)("no verified save naming P: %s, nothing delivered and said", async kind => {
    const r = await row(kind === "absent" ? { skipSave: true } : { saveProvider: "OTHER_PROVIDER" });
    expect(await r.read()).toBeNull();
    expect(await r.packet()).toContain("No previous transcript was supplied");
  });
  it("no replacement: successful continued conversation releases its unused link", async () => {
    const r = await row(), { previousSessionPinPath, releaseUnusedPreviousSessionPin } = await pinApis();
    const path = previousSessionPinPath(r.descriptor, r.runId, hash(r.original));
    expect((await stat(path)).nlink).toBe(2);
    await db.update(heartbeatRuns).set({ status: "succeeded", sessionIdAfter: r.providerId }).where(eq(heartbeatRuns.id, r.runId));
    await releaseUnusedPreviousSessionPin(db, r.companyId, r.runId);
    await expect(stat(path)).rejects.toMatchObject({ code: "ENOENT" });
    expect((await r.stored()).runnerProfileJson?.previousProviderSessionPin).toMatchObject({ status: "released" });
  });
  it("a delivered replacement retains the scoped last copy after two publications", async () => {
    const r = await row(), { previousSessionPinPath, releaseUnusedPreviousSessionPin } = await pinApis();
    await r.save("NEXT"); await r.save("LATEST");
    expect(await r.packet()).toContain("PINNED_OLD_UNRESOLVED");
    await db.update(heartbeatRuns).set({ status: "succeeded", sessionIdAfter: "replacement-provider" }).where(eq(heartbeatRuns.id, r.runId));
    await releaseUnusedPreviousSessionPin(db, r.companyId, r.runId);
    const path = previousSessionPinPath(r.descriptor, r.runId, hash(r.original));
    expect((await stat(path)).nlink).toBe(1);
    expect(hash(await readFile(path))).toBe(hash(r.original));
  });
  it("hash mismatch delivers nothing and never substitutes current", async () => {
    const r = await row();
    const profile = (await r.stored()).runnerProfileJson as Record<string, any>;
    const pin = profile.previousProviderSessionPin;
    expect(pin?.status).toBe("pinned");
    const { previousSessionPinPath } = await pinApis();
    const path = previousSessionPinPath(r.descriptor, r.runId, pin.sha256);
    const changed = Buffer.from(r.original.toString().replace("PINNED_", "TAMPER_"));
    expect(changed.length).toBe(r.original.length); // no size mismatch can mask the hash check
    await writeFile(path, changed);
    await r.save("PINNED_OLD_UNRESOLVED"); // a matching current is NOT a fallback
    expect((await r.stored()).runnerProfileJson?.previousProviderSessionPin).toMatchObject({ sha256: hash(r.original) });
    expect(await r.read()).toBeNull();
    expect(await r.packet()).toContain("No previous transcript was supplied");
    // Also reject a corrupt receipt rather than hashing a new path at delivery.
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...profile, previousProviderSessionPin: { ...pin, sha256: "0".repeat(64) } } }).where(eq(heartbeatRuns.id, r.runId));
    expect(await r.read()).toBeNull();
  });
});
