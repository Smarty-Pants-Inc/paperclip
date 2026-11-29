// Keep reason: N1/N3 exact saved-byte custody, N4 owner policy and cross-task/agent isolation.
import { createHash, randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import fs, { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agents, assets, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { logger } from "../../middleware/logger.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeHarnessBackupManifest, nativeSessionScopeKey, readPreviousProviderSessionSource, scopedRunnerdStateRoot } from "./native-session-executor.js";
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
import { secretService } from "../secrets.js";
import * as redaction from "../run-secret-redaction.js";
import * as saves from "./previous-provider-session-save.js";
import * as backupStorage from "./native-harness-backup-storage.js";
import * as executor from "./native-session-executor.js";

vi.mock("node:fs/promises", async importOriginal => {
  const original = await importOriginal<typeof import("node:fs/promises")>();
  const files = { ...original };
  return { ...original, default: files, link: (...args: Parameters<typeof original.link>) => files.link(...args) };
});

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
  afterEach(() => vi.restoreAllMocks());
  afterAll(async () => { await database?.cleanup(); vi.unstubAllEnvs(); await rm(home, { recursive: true, force: true }); });
  async function row(input: { noCopies?: boolean; companyId?: string; agentId?: string; issueId?: string; marker?: string; person?: string; chat?: boolean; skipSave?: boolean; saveProvider?: string; ownWorkPin?: boolean; deferCapture?: boolean } = {}) {
    const companyId = input.companyId ?? randomUUID(), agentId = input.agentId ?? randomUUID(), issueId = input.issueId ?? randomUUID(), oldRunId = randomUUID(), runId = randomUUID();
    const normalized = randomUUID(), runnerInstanceId = randomUUID(), providerId = `previous-${randomUUID()}`, person = input.person ?? `owner-${randomUUID()}`;
    await db.insert(companies).values({ id: companyId, name: "Pin cells", issuePrefix: `PIN${randomUUID().slice(0, 8)}` }).onConflictDoNothing();
    const adapterConfig = input.noCopies ? await secretService(db).normalizeAdapterConfigForPersistence(companyId,
      { env: { LANGFUSE_TRACING_ENABLED: "false" } }) : {};
    await db.insert(agents).values({ id: agentId, companyId, name: "Pin owner", adapterType: "paperclip_runner", adapterConfig }).onConflictDoNothing();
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
    async function save(text: string, namedProvider = providerId, pendingName = `pending-${randomUUID()}`, completedAt = savedAt) {
      const pending = join(root, "failover-backups", pendingName);
      await mkdir(dirname(join(pending, relative)), { recursive: true, mode: 0o700 });
      await writeFile(join(pending, relative), transcript(namedProvider, text), { mode: 0o600 });
      const manifest = buildNativeHarnessBackupManifest({ backupRoot: pending, execution, runnerInstanceId,
        providerSessionIdentity: { providerSessionId: namedProvider }, sourceProviderLeaseId: "pin-fixture", completedAt });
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
    return { companyId, agentId, issueId, oldRunId, runId, providerId, person, original, root, relative, save, capture, descriptor, read, packet, stored, execution, storage, runnerInstanceId };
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
    expect(pin).toMatchObject({ status: "unavailable", refusalCode: "previous_session_owner_has_not_allowed_handover" });
    expect(pin.sha256).toBeUndefined(); expect(pin.location).toBeUndefined();
    expect((await stat(join(r.root, "failover-backups", "current", r.relative))).nlink).toBe(1);
    expect(await r.packet()).toContain("previous_session_owner_has_not_allowed_handover");
    const fullPacket = await createNativeSessionHandoffLoader({ db, companyId: r.companyId, issueId: r.issueId, agentId: r.agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "person_retry" } })(48_000, r.read);
    expect(fullPacket).toContain("previous_session_owner_has_not_allowed_handover");
    expect(fullPacket).not.toContain("PINNED_OLD_UNRESOLVED");
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
  });
  it("(e control) an unlisted agent without the flag pins and delivers", async () => {
    const listed = await row({ person: "pin-no-copy-owner" });
    const r = await row({ companyId: listed.companyId });
    expect((await r.read())?.bytes).toEqual(r.original);
    expect(await r.packet()).toContain(`as of ${savedAt}, 1 saved visible turns`);
  });
  // R3: peer-reviewed fail-open cases; all new refusal cells must fail on 3e2a9808.
  it.each([
    { label: "secret ref", value: { type: "secret_ref", secretId: randomUUID() } },
    { label: "user secret ref", value: { type: "user_secret_ref", secretName: "privacy" } },
    { label: "number", value: 0 },
    { label: "boolean true", value: true }, { label: "null", value: null },
    { label: "missing value", value: { type: "plain" } },
    { label: "nonstring plain value", value: { type: "plain", value: false } },
    { label: "untyped object", value: { value: "false" } },
    { label: "array", value: ["false"] },
  ])("r3 unreadable $label refuses pin and carrier", async ({ value }) => {
    const r = await row({ deferCapture: true });
    await db.update(agents).set({ adapterConfig: { env: { LANGFUSE_TRACING_ENABLED: value } } }).where(eq(agents.id, r.agentId));
    const source = (await r.capture())!;
    expect(await r.read(source)).toBeNull();
    expect((await r.stored()).runnerProfileJson?.previousProviderSessionPin).toMatchObject({ status: "unavailable", refusalCode: "previous_session_owner_has_not_allowed_handover" });
    expect((await stat(join(r.root, "failover-backups", "current", r.relative))).nlink).toBe(1);
    expect(await r.packet(source)).toContain("previous_session_owner_has_not_allowed_handover");
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
  });
  it.each(["false", "true"])("r3 persistence road stores plain %s with the intended policy", async value => {
    const r = await row({ deferCapture: true });
    const adapterConfig = await secretService(db).normalizeAdapterConfigForPersistence(r.companyId, { env: { LANGFUSE_TRACING_ENABLED: value } });
    expect(adapterConfig.env).toEqual({ LANGFUSE_TRACING_ENABLED: { type: "plain", value } });
    await db.update(agents).set({ adapterConfig }).where(eq(agents.id, r.agentId));
    const source = (await r.capture())!;
    expect(Boolean(await r.read(source))).toBe(value === "true");
    expect(await r.packet(source)).toContain(value === "true" ? "PINNED_OLD_UNRESOLVED" : "previous_session_owner_has_not_allowed_handover");
  });
  it.each((["raw", "normalized", "normalized-plain"] as const).flatMap(form =>
    ["False", " FALSE ", "true", "0", "off"].map(value => ({ form, value, forbidden: value === "False" || value === " FALSE " }))))(
    "privacy predicate B $form '$value' preserves pin and carrier policy", async ({ form, value, forbidden }) => {
      const r = await row({ deferCapture: true });
      const config = { env: { LANGFUSE_TRACING_ENABLED: form === "normalized-plain" ? { type: "plain", value } : value } };
      const adapterConfig = form === "raw" ? config : await secretService(db).normalizeAdapterConfigForPersistence(r.companyId, config);
      if (form !== "raw") expect(adapterConfig.env).toEqual({ LANGFUSE_TRACING_ENABLED: { type: "plain", value } });
      await db.update(agents).set({ adapterConfig }).where(eq(agents.id, r.agentId));
      const source = (await r.capture())!;
      expect(Boolean(await r.read(source))).toBe(!forbidden);
      expect((await stat(join(r.root, "failover-backups", "current", r.relative))).nlink).toBe(forbidden ? 1 : 2);
      expect(await r.packet(source)).toContain(forbidden ? "previous_session_owner_has_not_allowed_handover" : "PINNED_OLD_UNRESOLVED");
      expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
    });
  it.each(["secret-scan", "upload"] as const)("r3 ordinary carrier late no-copies during %s leaves no attachment or stored file", async when => {
    const r = await row({ chat: false });
    const forbid = async () => {
      const adapterConfig = await secretService(db).normalizeAdapterConfigForPersistence(r.companyId, { env: { LANGFUSE_TRACING_ENABLED: "false" } });
      await db.update(agents).set({ adapterConfig }).where(eq(agents.id, r.agentId));
    };
    if (when === "secret-scan") {
      const original = redaction.createRunSecretRedactionRegistry;
      vi.spyOn(redaction, "createRunSecretRedactionRegistry").mockImplementation(database => {
        const registry = original(database);
        return { ...registry, redactionValuesForRun: async (...args) => { const values = await registry.redactionValuesForRun(...args); await forbid(); return values; } };
      });
    }
    let objectKey: string | undefined;
    const put = r.storage.putFile.bind(r.storage);
    const uploads = vi.spyOn(r.storage, "putFile").mockImplementation(async input => {
      const stored = await put(input); objectKey = stored.objectKey;
      if (when === "upload") await forbid();
      return stored;
    });
    const packet = await r.packet();
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
    if (when === "secret-scan") expect(uploads).not.toHaveBeenCalled();
    if (objectKey) expect((await r.storage.headObject(r.companyId, objectKey)).exists).toBe(false);
    expect(packet).toContain("previous_session_owner_has_not_allowed_handover");
    expect(packet).not.toContain("task_attachment");
    expect(packet).not.toContain("PINNED_OLD_UNRESOLVED");
  });
  // R4: real SQL/storage boundaries; only the transaction's answer is injected.
  it.each(["commit-ack-loss", "rollback"] as const)("r4 attachment %s keeps uploaded bytes and logs once", async fault => {
    const r = await row({ chat: false }), put = r.storage.putFile.bind(r.storage);
    const warnings = vi.spyOn(logger, "warn").mockImplementation(() => {});
    let uploaded: { objectKey: string; bytes: Buffer } | undefined, injected = false;
    vi.spyOn(r.storage, "putFile").mockImplementation(async input => {
      const stored = await put(input);
      uploaded = { objectKey: stored.objectKey, bytes: Buffer.from(input.body as Buffer) };
      return stored;
    });
    const transaction = db.transaction.bind(db);
    vi.spyOn(db, "transaction").mockImplementation(async (callback, options) => {
      const result = await transaction(async tx => {
        const value = await callback(tx);
        if (!injected && fault === "rollback" && uploaded && value && typeof value === "object" &&
            "objectKey" in value && value.objectKey === uploaded.objectKey) {
          injected = true;
          throw new Error("injected real registration rollback");
        }
        return value;
      }, options);
      // The real transaction (including its attachment/asset rows) committed.
      // Reject only its acknowledgement, never the SQL work or storage upload.
      if (!injected && fault === "commit-ack-loss" && uploaded && result && typeof result === "object" &&
          "objectKey" in result && result.objectKey === uploaded.objectKey) {
        injected = true;
        throw new Error("injected lost commit acknowledgement");
      }
      return result;
    });
    expect(await r.packet()).toContain("previous_session_source_or_carrier_unavailable");
    expect(injected).toBe(true); expect(uploaded).toBeDefined();
    const attachments = await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId));
    if (fault === "rollback") {
      expect(attachments).toHaveLength(0);
      expect(await db.select().from(assets).where(eq(assets.objectKey, uploaded!.objectKey))).toHaveLength(0);
    } else {
      expect(attachments).toHaveLength(1);
      const retry = await r.packet();
      expect(retry).toContain("task_attachment"); expect(retry).toContain(attachments[0]!.assetId);
      expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toEqual(attachments);
      const [asset] = await db.select().from(assets).where(eq(assets.id, attachments[0]!.assetId));
      expect(asset!.objectKey).toBe(uploaded!.objectKey); expect(asset!.sha256).toBe(hash(uploaded!.bytes));
    }
    expect((await r.storage.headObject(r.companyId, uploaded!.objectKey)).exists).toBe(true);
    const object = await r.storage.getObject(r.companyId, uploaded!.objectKey), chunks: Buffer[] = [];
    for await (const chunk of object.stream) chunks.push(Buffer.from(chunk));
    const bytes = Buffer.concat(chunks);
    expect(bytes).toEqual(uploaded!.bytes); expect(bytes.toString()).toContain("PINNED_OLD_UNRESOLVED");
    expect(warnings.mock.calls).toEqual([[{ objectKey: uploaded!.objectKey, issueId: r.issueId, runId: r.runId },
      "Previous-conversation upload retained for collection: registration did not return an explicit empty result"]]);
    expect(JSON.stringify(warnings.mock.calls)).not.toContain("PINNED_OLD_UNRESOLVED");
    expect(JSON.stringify(warnings.mock.calls)).not.toContain("injected");
  });
  it("r5 concurrent registration deletes only the losing attempt's distinct upload", async () => {
    const r = await row({ chat: false }), put = r.storage.putFile.bind(r.storage);
    const warnings = vi.spyOn(logger, "warn").mockImplementation(() => {});
    const uploads: { objectKey: string; bytes: Buffer }[] = [];
    let release: () => void;
    const bothUploaded = new Promise<void>(resolve => { release = resolve; });
    vi.spyOn(r.storage, "putFile").mockImplementation(async input => {
      const stored = await put(input);
      uploads.push({ objectKey: stored.objectKey, bytes: Buffer.from(input.body as Buffer) });
      if (uploads.length === 2) release();
      await bothUploaded;
      return stored;
    });
    const deletes = vi.spyOn(r.storage, "deleteObject");
    const packets = await Promise.all([r.packet(), r.packet()]);
    expect(uploads).toHaveLength(2);
    expect(new Set(uploads.map(upload => upload.objectKey)).size).toBe(2);
    const attachments = await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId));
    expect(attachments).toHaveLength(1);
    const [asset] = await db.select().from(assets).where(eq(assets.id, attachments[0]!.assetId));
    const winner = uploads.find(upload => upload.objectKey === asset!.objectKey)!;
    const loser = uploads.find(upload => upload.objectKey !== asset!.objectKey)!;
    expect(winner).toBeDefined(); expect(loser).toBeDefined();
    for (const packet of packets) expect(packet).toContain(attachments[0]!.id);
    expect((await r.storage.headObject(r.companyId, loser.objectKey)).exists).toBe(false);
    expect((await r.storage.headObject(r.companyId, winner.objectKey)).exists).toBe(true);
    const object = await r.storage.getObject(r.companyId, winner.objectKey), chunks: Buffer[] = [];
    for await (const chunk of object.stream) chunks.push(Buffer.from(chunk));
    expect(Buffer.concat(chunks)).toEqual(winner.bytes);
    expect(asset!.sha256).toBe(hash(winner.bytes));
    expect(deletes.mock.calls).toEqual([[r.companyId, loser.objectKey]]);
    expect(warnings).not.toHaveBeenCalled();
  });
  // STEER 2026-11-29 17:50Z supersedes r4's unconditional abandoned-link deletion.
  it("r5 changed save after link retains its last name and records unavailable", async () => {
    const r = await row({ deferCapture: true }), link = fs.link;
    const warnings = vi.spyOn(logger, "warn").mockImplementation(() => {});
    let destination: string | undefined;
    vi.spyOn(fs, "link").mockImplementation(async (source, target) => {
      await link(source, target); destination = String(target);
      await r.save("NEW_SAVE_AFTER_LINK");
    });
    const source = (await r.capture())!;
    expect(destination).toBeDefined();
    expect(await readFile(destination!)).toEqual(r.original);
    expect((await stat(destination!)).nlink).toBe(1);
    expect((await r.stored()).runnerProfileJson?.previousProviderSessionPin).toMatchObject({ status: "unavailable", refusalCode: "previous_session_verified_save_unavailable" });
    expect(await r.read(source)).toBeNull();
    expect(await r.packet(source)).toContain("No previous transcript was supplied");
    expect(await r.packet(source)).not.toContain("NEW_SAVE_AFTER_LINK");
    await r.capture();
    expect(warnings.mock.calls).toEqual([[{ key: destination, issueId: r.issueId, runId: r.runId, sha256: hash(r.original) },
      "Previous-conversation pin retained for collection: changed save has no verified keeper"]]);
    expect(JSON.stringify(warnings.mock.calls)).not.toContain("PINNED_OLD_UNRESOLVED");
  });
  it("r5 two publications after linking retain and log the only saved bytes once", async () => {
    const r = await row({ deferCapture: true }), link = fs.link;
    const warnings = vi.spyOn(logger, "warn").mockImplementation(() => {});
    let destination: string | undefined;
    vi.spyOn(fs, "link").mockImplementation(async (source, target) => {
      await link(source, target); destination = String(target);
      await r.save("NEXT_GENERATION"); await r.save("LATEST_GENERATION");
    });
    const source = (await r.capture())!;
    expect(await readFile(destination!)).toEqual(r.original);
    expect((await stat(destination!)).nlink).toBe(1);
    expect(await readFile(join(r.root, "failover-backups", "current", r.relative), "utf8")).toContain("LATEST_GENERATION");
    await expect(stat(join(r.root, "failover-backups", "previous"))).rejects.toMatchObject({ code: "ENOENT" });
    expect(await r.read(source)).toBeNull();
    expect(await r.packet(source)).toContain("No previous transcript was supplied");
    await r.capture();
    expect(warnings.mock.calls).toEqual([[{ key: destination, issueId: r.issueId, runId: r.runId, sha256: hash(r.original) },
      "Previous-conversation pin retained for collection: changed save has no verified keeper"]]);
    expect(JSON.stringify(warnings.mock.calls)).not.toContain("PINNED_OLD_UNRESOLVED");
  });
  it.each(["current", "previous"] as const)("r6 same sha in published %s retains the abandoned pin for collection", async generation => {
    const r = await row({ deferCapture: true }), link = fs.link;
    const warnings = vi.spyOn(logger, "warn").mockImplementation(() => {});
    let destination: string | undefined;
    vi.spyOn(fs, "link").mockImplementation(async (source, target) => {
      await link(source, target); destination = String(target);
      if (generation === "current") {
        await r.save("PINNED_OLD_UNRESOLVED", r.providerId, `pending-${randomUUID()}`, "2026-11-28T23:00:01.000Z");
      } else {
        // A published previous generation can survive an interrupted publication.
        const manifest = await readFile(join(r.root, "failover-backups", "current", "manifest.json"));
        await r.save("NEW_CURRENT");
        const previous = join(r.root, "failover-backups", "previous");
        await mkdir(dirname(join(previous, r.relative)), { recursive: true, mode: 0o700 });
        await writeFile(join(previous, r.relative), r.original, { mode: 0o600 });
        await writeFile(join(previous, "manifest.json"), manifest, { mode: 0o600 });
      }
    });
    const source = (await r.capture())!;
    expect(await readFile(destination!)).toEqual(r.original);
    expect(hash(await readFile(join(r.root, "failover-backups", generation, r.relative)))).toBe(hash(r.original));
    expect((await r.stored()).runnerProfileJson?.previousProviderSessionPin).toMatchObject({ status: "unavailable", refusalCode: "previous_session_verified_save_unavailable" });
    expect(await r.read(source)).toBeNull();
    expect(await r.packet(source)).toContain("No previous transcript was supplied");
    await r.capture();
    expect(warnings.mock.calls).toEqual([[{ key: destination, issueId: r.issueId, runId: r.runId, sha256: hash(r.original) },
      "Previous-conversation pin retained for collection: changed save keeper verified but not held"]]);
    expect(JSON.stringify(warnings.mock.calls)).not.toContain("PINNED_OLD_UNRESOLVED");
  });
  // Keep reason: never-OK trace loss when a verified keeper is not held.
  it("r6 publication after keeper verification keeps the pin and warns exactly once", async () => {
    const r = await row({ deferCapture: true }), link = fs.link, verify = executor.verifyNativeHarnessBackupStreamed;
    const warnings = vi.spyOn(logger, "warn").mockImplementation(() => {});
    let destination: string | undefined, verifications = 0, verifiedSha: string | undefined;
    vi.spyOn(fs, "link").mockImplementation(async (source, target) => {
      await link(source, target); destination = String(target);
      await r.save("PINNED_OLD_UNRESOLVED", r.providerId, `pending-${randomUUID()}`, "2026-11-28T23:00:01.000Z");
    });
    vi.spyOn(executor, "verifyNativeHarnessBackupStreamed").mockImplementation(async input => {
      const verified = await verify(input);
      // Initial selection, changed-generation recheck, then sameBytes keeper.
      // Return the REAL verified result, but publish away its unheld tree first.
      if (input.root === r.root && ++verifications === 3) {
        expect(verified).not.toBeNull();
        verifiedSha = hash(await readFile(join(verified!.root, r.relative)));
        expect(verifiedSha).toBe(hash(r.original));
        await r.save("PUBLICATION_AFTER_KEEPER_VERIFIED");
      }
      return verified;
    });
    const source = (await r.capture())!;
    expect(verifiedSha).toBe(hash(r.original));
    expect(await readFile(join(r.root, "failover-backups", "current", r.relative), "utf8")).toContain("PUBLICATION_AFTER_KEEPER_VERIFIED");
    await expect(stat(join(r.root, "failover-backups", "previous"))).rejects.toMatchObject({ code: "ENOENT" });
    expect(await readFile(destination!)).toEqual(r.original);
    expect((await stat(destination!)).nlink).toBe(1);
    expect(await r.read(source)).toBeNull();
    expect(await r.packet(source)).toContain("No previous transcript was supplied");
    expect((await r.stored()).runnerProfileJson?.previousProviderSessionPin).toMatchObject({ status: "unavailable", refusalCode: "previous_session_verified_save_unavailable" });
    await r.capture();
    expect(warnings.mock.calls).toEqual([[{ key: destination, issueId: r.issueId, runId: r.runId, sha256: hash(r.original) },
      "Previous-conversation pin retained for collection: changed save keeper verified but not held"]]);
    expect(JSON.stringify(warnings.mock.calls)).not.toContain("PINNED_OLD_UNRESOLVED");
  });
  it.each([true, false])("r6 durable keeper exact-byte match %s retains the pin and names verification", async matching => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "51".repeat(32));
    const r = await row({ deferCapture: true }), link = fs.link, bootId = randomUUID(), leaseOwner = randomUUID();
    await db.insert(nativeRunFinalizations).values({ companyId: r.companyId, issueId: r.issueId, runId: r.oldRunId,
      phase: "running", controllerBootId: bootId, controllerGeneration: 1, leaseOwner, leaseExpiresAt: new Date(Date.now() + 120_000) });
    await db.update(issues).set({ executionRunId: r.oldRunId }).where(eq(issues.id, r.issueId));
    if (!matching) await r.save("DIFFERENT_DURABLE_BYTES");
    await backupStorage.persistNativeHarnessBackup({ db, storage: r.storage, scopeDigest: hash(nativeSessionScopeKey(r.execution)),
      root: join(r.root, "failover-backups", "current"),
      owner: { companyId: r.companyId, issueId: r.issueId, runId: r.oldRunId, authorityRunId: r.oldRunId, bootId, generation: 1, leaseOwner } });
    if (!matching) await r.save("PINNED_OLD_UNRESOLVED");
    vi.spyOn(backupStorage, "durableNativeHarnessStorage").mockReturnValue(r.storage);
    const warnings = vi.spyOn(logger, "warn").mockImplementation(() => {});
    let destination: string | undefined;
    vi.spyOn(fs, "link").mockImplementation(async (source, target) => {
      await link(source, target); destination = String(target);
      await r.save("NEXT_GENERATION"); await r.save("LATEST_GENERATION");
    });
    const source = (await r.capture())!;
    expect(await readFile(destination!)).toEqual(r.original);
    expect((await stat(destination!)).nlink).toBe(1);
    expect(await r.read(source)).toBeNull();
    expect(await r.packet(source)).toContain("No previous transcript was supplied");
    expect((await r.stored()).runnerProfileJson?.previousProviderSessionPin).toMatchObject({ status: "unavailable" });
    await r.capture();
    expect(warnings.mock.calls).toEqual([[{ key: destination, issueId: r.issueId, runId: r.runId, sha256: hash(r.original) }, matching
      ? "Previous-conversation pin retained for collection: changed save keeper verified but not held"
      : "Previous-conversation pin retained for collection: changed save has no verified keeper"]]);
    expect(JSON.stringify(warnings.mock.calls)).not.toContain("PINNED_OLD_UNRESOLVED");
  });
  it("r3 inline carrier late no-copies during secret scan delivers no bytes, said", async () => {
    const r = await row();
    const original = redaction.createRunSecretRedactionRegistry;
    vi.spyOn(redaction, "createRunSecretRedactionRegistry").mockImplementation(database => {
      const registry = original(database);
      return { ...registry, redactionValuesForRun: async (...args) => {
        const values = await registry.redactionValuesForRun(...args);
        await db.update(agents).set({ adapterConfig: { env: { LANGFUSE_TRACING_ENABLED: "false" } } }).where(eq(agents.id, r.agentId));
        return values;
      } };
    });
    const packet = await r.packet();
    expect(packet).toContain("previous_session_owner_has_not_allowed_handover");
    expect(packet).not.toContain("PINNED_OLD_UNRESOLVED");
    expect(packet).not.toContain('"kind":"inline"');
  });
  it("r3 pin receipt late no-copies removes the uncommitted link and refuses", async () => {
    const r = await row({ deferCapture: true }), pin = saves.pinPreviousProviderSessionSave;
    vi.spyOn(saves, "pinPreviousProviderSessionSave").mockImplementation(async input => {
      const saved = await pin(input);
      expect(saved?.location).toEqual({ kind: "link" });
      await db.update(agents).set({ adapterConfig: { env: { LANGFUSE_TRACING_ENABLED: "false" } } }).where(eq(agents.id, r.agentId));
      return saved;
    });
    const source = (await r.capture())!;
    expect((await r.stored()).runnerProfileJson?.previousProviderSessionPin).toMatchObject({ status: "unavailable", refusalCode: "previous_session_owner_has_not_allowed_handover" });
    expect((await stat(join(r.root, "failover-backups", "current", r.relative))).nlink).toBe(1);
    expect(await r.packet(source)).toContain("previous_session_owner_has_not_allowed_handover");
    expect(await r.read(source)).toBeNull();
  });
  it("r3 sha mismatch immediately after link unlinks the new link (#21698)", async () => {
    const r = await row({ deferCapture: true }), link = fs.link;
    let destination: string | undefined;
    vi.spyOn(fs, "link").mockImplementation(async (source, target) => {
      await link(source, target); destination = String(target);
      await writeFile(target, transcript(r.providerId, "TAMPERED_AFTER_LINK"));
    });
    const source = (await r.capture())!;
    expect(destination).toBeDefined();
    await expect(stat(destination!)).rejects.toMatchObject({ code: "ENOENT" });
    expect((await stat(join(r.root, "failover-backups", "current", r.relative))).nlink).toBe(1);
    expect(await r.read(source)).toBeNull();
    expect(await r.packet(source)).toContain("No previous transcript was supplied");
  });
  it("r3 real caller captures durable-only P, then delivers exact superseded bytes or refuses missing/wrong object", async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "51".repeat(32));
    const r = await row({ deferCapture: true }), bootId = randomUUID(), leaseOwner = randomUUID();
    await db.insert(nativeRunFinalizations).values({ companyId: r.companyId, issueId: r.issueId, runId: r.oldRunId,
      phase: "running", controllerBootId: bootId, controllerGeneration: 1, leaseOwner, leaseExpiresAt: new Date(Date.now() + 120_000) });
    await db.update(issues).set({ executionRunId: r.oldRunId }).where(eq(issues.id, r.issueId));
    const scopeDigest = hash(nativeSessionScopeKey(r.execution));
    const persist = async () => {
      const root = join(r.root, "failover-backups", "current");
      await backupStorage.persistNativeHarnessBackup({ db, storage: r.storage, scopeDigest, root,
        owner: { companyId: r.companyId, issueId: r.issueId, runId: r.oldRunId, authorityRunId: r.oldRunId, bootId, generation: 1, leaseOwner } });
      const [current] = await db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, r.companyId),
        eq(nativeHarnessBackups.scopeDigest, scopeDigest), eq(nativeHarnessBackups.status, "current")));
      expect(current).toBeDefined();
      return current!;
    };
    const first = await persist();
    await r.save("NEWER_DURABLE_PROVIDER", "OTHER_DURABLE_PROVIDER");
    await persist();
    await rm(join(r.root, "failover-backups"), { recursive: true, force: true });
    vi.spyOn(backupStorage, "durableNativeHarnessStorage").mockReturnValue(r.storage);
    const source = (await r.capture())!;
    expect((await r.stored()).runnerProfileJson?.previousProviderSessionPin).toMatchObject({ status: "pinned", location: { kind: "durable", backupId: first.id }, sha256: hash(r.original) });
    expect((await r.read(source))?.bytes).toEqual(r.original);
    const packet = await r.packet(source);
    expect(packet).toContain("PINNED_OLD_UNRESOLVED"); expect(packet).not.toContain("NEWER_DURABLE_PROVIDER");
    await db.update(nativeHarnessBackups).set({ manifestSha256: `sha256:${"0".repeat(64)}` }).where(eq(nativeHarnessBackups.id, first.id));
    expect(await r.read(source)).toBeNull();
    await db.update(nativeHarnessBackups).set({ manifestSha256: first.manifestSha256 }).where(eq(nativeHarnessBackups.id, first.id));
    await r.storage.deleteObject(r.companyId, (first.reference as { objectKey: string }).objectKey);
    expect(await r.read(source)).toBeNull();
    expect(await r.packet(source)).toContain("No previous transcript was supplied");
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
