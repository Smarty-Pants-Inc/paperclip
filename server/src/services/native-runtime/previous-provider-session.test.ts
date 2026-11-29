import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readFile, writeFile, rm, mkdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agents, assets, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { createNativeSessionHandoffLoader } from "./native-session-handoff.js";
import { executeNativeSession, type NativeSession, type NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import type { FreshSessionHandoffLoader, PreviousSessionReader } from "./previous-provider-session.js";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";

// Deliberately runtime-loaded: each case also runs on the unmodified base,
// where the new owned module does not yet exist (recorded red API boundary).
const modulePath = "./previous-provider-session.ts";
const load = () => import(/* @vite-ignore */ modulePath) as Promise<typeof import("./previous-provider-session.js")>;
const hash = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");
const stamp = "2026-11-28T23:00:00.000Z";
function session(extra = "tool result", repetitions = 1) {
  const entries: Record<string, unknown>[] = [{ type: "session", version: 3, id: "provider-old", timestamp: stamp }];
  let parentId: string | null = null;
  const add = (id: string, message: unknown, parent = parentId) => {
    entries.push({ type: "message", id, parentId: parent, timestamp: stamp, message }); parentId = id;
  };
  add("u", { role: "user", content: "Finish the unposted report in draft.txt" });
  add("abandoned", { role: "assistant", content: [{ type: "text", text: "ABANDONED" }] });
  parentId = "u";
  for (let i = 0; i < repetitions; i++) {
    add(`a${i}`, { role: "assistant", content: [
      { type: "thinking", thinking: "HIDDEN", thinkingSignature: "OPAQUE" },
      { type: "text", text: `check ${i}` },
      { type: "toolCall", id: `c${i}`, name: "read", arguments: { path: "draft.txt" }, thoughtSignature: "SIGNATURE" },
      { type: "text", text: "after the call" },
    ] });
    add(`t${i}`, { role: "toolResult", toolCallId: `c${i}`, toolName: "read", content: [{ type: "text", text: extra }, { type: "image", data: "BINARY" }], details: { opaque: "DETAILS" } });
  }
  add("last", { role: "assistant", content: [{ type: "text", text: "Next: publish the checked draft, not yet posted." }] });
  return Buffer.from(entries.map(e => JSON.stringify(e)).join("\n") + "\n");
}
let directory: string;
beforeAll(async () => { directory = await mkdtemp(join(tmpdir(), "previous-session-")); });
afterAll(async () => { await rm(directory, { recursive: true, force: true }); });
async function fixture(bytes = session()) {
  const path = join(directory, `${randomUUID()}.jsonl`);
  await writeFile(path, bytes, { mode: 0o400 });
  return path;
}

describe("previous Pi session read-only renderer", () => {
  it("renders the active branch, ordered calls/results, never opaque state; preserves source SHA", async () => {
    const api = await load(), path = await fixture(), before = hash(await readFile(path));
    const result = api.renderPreviousPiSession(await api.readPreviousPiSessionFile(path));
    expect(result.status).toBe("rendered");
    if (result.status !== "rendered") throw new Error(result.code);
    expect(result.text).toContain("Finish the unposted report");
    expect(result.text.indexOf("TOOL CALL read")).toBeLessThan(result.text.indexOf("after the call"));
    expect(result.text.indexOf("after the call")).toBeLessThan(result.text.indexOf("TOOL RESULT read"));
    expect(result).toMatchObject({ turns: 1, toolCalls: 1, wholeOrCut: "whole", lastAt: stamp, sourceSha256: before });
    for (const excluded of ["ABANDONED", "HIDDEN", "OPAQUE", "SIGNATURE", "BINARY", "DETAILS"]) expect(result.text).not.toContain(excluded);
    expect(hash(await readFile(path))).toBe(before);
  });
  it("refuses a planted known key before cutting, with a named code and no transcript", async () => {
    const api = await load(), planted = "sk-proj-" + "x".repeat(48), path = await fixture(session("start" + "z".repeat(10_000) + planted + "end"));
    const before = hash(await readFile(path));
    const result = api.renderPreviousPiSession(await api.readPreviousPiSessionFile(path));
    expect(result).toEqual({ status: "refused", code: "previous_session_secret_known_key" });
    expect(JSON.stringify(result)).not.toContain(planted);
    expect(hash(await readFile(path))).toBe(before);
  });
  it("refuses registry matches, even in a part that the byte budget would omit", async () => {
    const api = await load(), secret = "dummy-registered-private-value", path = await fixture(session("x".repeat(10_000) + secret + "tail"));
    const result = api.renderPreviousPiSession(await api.readPreviousPiSessionFile(path), { secretValues: [secret], maxBytes: 4096 });
    expect(result).toEqual({ status: "refused", code: "previous_session_secret_registry_hit" });
  });
  it("cuts long Unicode tool results at UTF-8 boundaries and accounts for original/kept/omitted bytes", async () => {
    const api = await load(), output = "🦊".repeat(5000), path = await fixture(session(output));
    const result = api.renderPreviousPiSession(await api.readPreviousPiSessionFile(path));
    expect(result.status).toBe("rendered");
    if (result.status !== "rendered") throw new Error(result.code);
    expect(result.text).toContain("original=20000 kept=8192 omitted=11808 bytes");
    expect(result.text).not.toContain("�");
    expect(result.wholeOrCut).toBe("cut");
  });
  it("keeps first request and newest coherent call/result groups within the aggregate budget", async () => {
    const api = await load(), path = await fixture(session("🦊".repeat(5000), 80));
    const result = api.renderPreviousPiSession(await api.readPreviousPiSessionFile(path), { maxBytes: 25_000 });
    expect(result.status).toBe("rendered");
    if (result.status !== "rendered") throw new Error(result.code);
    expect(Buffer.byteLength(result.text)).toBeLessThanOrEqual(25_000);
    expect(result.text).toContain("Finish the unposted report");
    expect(result.text).toContain("call=c79");
    expect(result.text).not.toContain("call=c0\n");
    expect(result.text).toContain("omitted entries=");
    expect(result.text).toContain("partial");
  });
  it("fails closed on malformed trees and incomplete JSONL instead of guessing a branch", async () => {
    const api = await load();
    const bad = Buffer.from(session().toString().replace('"parentId":"t0"', '"parentId":"missing"'));
    expect(api.renderPreviousPiSession(bad)).toMatchObject({ status: "refused", code: "previous_session_tree_invalid" });
    expect(api.renderPreviousPiSession(Buffer.from(session().toString() + '{"type":'))).toMatchObject({ status: "refused", code: "previous_session_jsonl_invalid" });
  });
});

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("previous-session capture and fresh delivery (real PostgreSQL + files)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-previous-session-"); db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Previous-session tests", issuePrefix: "PST" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "general", adapterType: "paperclip_runner" });
  }, 120_000);
  afterAll(async () => { await database?.cleanup(); });
  async function row(chat = false) {
    const api = await load();
    const issueId = randomUUID(), oldRunId = randomUUID(), runId = randomUUID(), sessionId = randomUUID(), person = `person-${randomUUID()}`;
    await db.insert(issues).values({ id: issueId, companyId, title: "Finish draft", assigneeAgentId: agentId, status: "in_progress",
      ...(chat ? { conversationAgentId: agentId, conversationUserId: person, conversationState: "active", responsibleUserId: person, conversationSessionGeneration: 2 } : {}) });
    const execution = buildNativeExecutionInput({ companyId, agentId, runId: oldRunId, normalizedSessionId: sessionId, provider: "pi_rpc",
      issue: { id: issueId, identifier: "PST-1", title: "Finish draft", description: null, workMode: "standard" }, taskPrompt: "Finish draft",
      workspace: { id: randomUUID(), cwd: directory, repoUrl: null, repoRef: null, branchName: null }, runtimeContext: nativeRuntimeContextFixture(),
      completionContract: { id: randomUUID(), sha256: "a".repeat(64), schemaVersion: "paperclip.run-result.v1", contract: {
        revision: "1", objective: "Finish draft", criteria: [{ id: "objective", requirement: "Finish draft" }],
      } } });
    await db.insert(heartbeatRuns).values({ id: oldRunId, companyId, agentId, runtimeMode: "native", status: "failed", nativeIssueId: issueId,
      nativeSessionId: sessionId, runnerInstanceId: randomUUID(), responsibleUserId: chat ? person : null,
      createdAt: new Date("2026-11-28T22:00:00Z"), finishedAt: new Date(stamp),
      contextSnapshot: { issueId, ...(chat ? { conversationSessionGeneration: 2 } : {}) }, runnerProfileJson: { nativeExecutionInput: execution } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, status: "running", responsibleUserId: chat ? person : null });
    const descriptor = await api.capturePreviousProviderSession({ db, companyId, issueId, agentId, currentRunId: runId, before: new Date(), preferredRunId: oldRunId });
    expect(descriptor).toMatchObject({ sourceRunId: oldRunId, normalizedSessionId: sessionId });
    const path = await fixture();
    const storage = createStorageService(createLocalDiskStorageProvider(join(directory, "storage")));
    return { api, descriptor: descriptor!, issueId, oldRunId, runId, sessionId, execution, path, storage };
  }
  async function recordFreshFirstInput(r: Awaited<ReturnType<typeof row>>, loader: FreshSessionHandoffLoader, reader: PreviousSessionReader) {
    const sessionId = randomUUID(), runnerInstanceId = randomUUID(), controlPlaneInstanceId = randomUUID();
    const execution = { ...r.execution, binding: { ...r.execution.binding, runId: r.runId }, session: { ...r.execution.session, normalizedSessionId: sessionId } };
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeSessionId: sessionId, runnerInstanceId,
      completionContractId: execution.completionContract.id, completionContractSha256: execution.completionContract.sha256 }).where(eq(heartbeatRuns.id, r.runId));
    const identity = { companyId, agentId, issueId: r.issueId, runId: r.runId, sessionId };
    const wire = join(directory, `${r.runId}-first-input.json`);
    const capabilities = { resume: false, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    // A recording provider boundary; all history, attachments and control-plane
    // persistence are REAL. This proves the submitted envelope, not live Pi.
    const session: NativeSession = {
      identity: () => identity, capabilities: async () => capabilities,
      async *events() {},
      async startTurn(turn) { await writeFile(wire, turn.message.text, { mode: 0o600 }); throw new Error("recorded-first-provider-input"); },
      async result() { return null; },
      async snapshot() { return { backendKind: "remote", sessionId: "recording-driver", identity, providerSessionId: "recording-provider", cursor: null, activeTurnId: null, pendingRuntimeRequests: [], lineage: [] }; },
      async close() {},
    };
    const backend: NativeSessionBackend = {
      async descriptor() { return { kind: "remote", name: "first-input-recorder", version: "1", capabilities,
        runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }; },
      async openSession() { return session; },
    };
    const controlPlane = new PaperclipControlPlanePort(db, { ...identity, sourceInstanceId: runnerInstanceId,
      controlPlaneSourceInstanceId: controlPlaneInstanceId, completionContractId: execution.completionContract.id,
      completionContractSha256: execution.completionContract.sha256 });
    await expect(executeNativeSession({ input: execution, backend, controlPlane, runnerInstanceId, controlPlaneInstanceId,
      getFreshSessionHandoff: () => loader(undefined, reader), requireSessionCloseBeforeReturn: true })).rejects.toThrow("recorded-first-provider-input");
    return JSON.parse(await readFile(wire, "utf8")) as { task: { prompt: string } };
  }
  it("captures before reset and gives an agent task ONE asset carrier + first instruction, idempotently", async () => {
    const r = await row();
    const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "person_retry", storage: r.storage } });
    const reader = async () => ({ bytes: await r.api.readPreviousPiSessionFile(r.path), source: "same_sandbox" as const });
    const text = await loader(undefined, reader);
    expect(text?.split("\n")[0]).toMatch(/^A previous conversation on this task ended without being continued\. Before proceeding, read /);
    expect(text).toContain('"kind":"previous_provider_session"');
    expect(text).toContain("NOTICE: person_retry");
    expect(text).toContain('GET /api/assets/{assetId}/content');
    expect(text).toContain('"limitBytes":24576');
    expect(text).not.toContain("read_task_attachment");
    const firstInput = await recordFreshFirstInput(r, loader, reader);
    expect(firstInput.task.prompt.split("\n")[0]).toBe(text?.split("\n")[0]);
    expect(firstInput.task.prompt).toContain("previous_provider_session");
    // A new closure (server preparation retry), not just a memoized call.
    const again = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "person_retry", storage: r.storage } });
    await again(undefined, reader);
    const attachments = await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId));
    expect(attachments).toHaveLength(1);
    const [asset] = await db.select().from(assets).where(eq(assets.id, attachments[0]!.assetId));
    const object = await r.storage.getObject(companyId, asset.objectKey), chunks: Buffer[] = [];
    for await (const chunk of object.stream) chunks.push(Buffer.from(chunk));
    const body = Buffer.concat(chunks);
    const packet = JSON.parse(text!.split("\n").find(line => line.startsWith('{"schema":"paperclip.previous-provider-session-handoff.v1"'))!);
    expect(hash(body)).toBe(packet.entries[0].sha256);
    expect(asset.sha256).toBe(hash(body));
    expect(body.toString()).toContain("Finish the unposted report");
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, r.issueId));
    expect(comments.filter(comment => comment.body.startsWith("NOTICE: person_retry"))).toHaveLength(1);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, r.runId));
    expect(JSON.stringify(run.contextSnapshot)).not.toContain("unposted report");
  });
  it("carries a person's chat inline, with no task attachment or persisted transcript", async () => {
    const r = await row(true);
    const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "provider_started_fresh_without_recovery", storage: r.storage } });
    const text = await loader(24_000, async () => ({ bytes: await r.api.readPreviousPiSessionFile(r.path), source: "verified_harness_save" }));
    expect(text).toContain("inline previous-conversation transcript");
    expect(text).toContain("Finish the unposted report");
    expect(text).toContain('"coverage":"verified_saved_snapshot_unknown_tail"');
    expect(text).toContain("later turns or file writes may be absent");
    const firstInput = await recordFreshFirstInput(r, loader, async () => ({ bytes: await r.api.readPreviousPiSessionFile(r.path), source: "verified_harness_save" }));
    expect(firstInput.task.prompt).toContain("inline previous-conversation transcript");
    expect(firstInput.task.prompt).toContain("Finish the unposted report");
    expect(Buffer.byteLength(JSON.stringify(text))).toBeLessThan(24_000);
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, r.runId));
    expect(JSON.stringify(run)).not.toContain("unposted report");
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, r.issueId));
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, r.runId));
    expect(JSON.stringify({ comments, events })).not.toContain("unposted report");
  });
  it("does not cross /new generation, reassignment or responsible-person boundaries", async () => {
    const r = await row(true);
    const capture = () => r.api.capturePreviousProviderSession({ db, companyId, issueId: r.issueId, agentId, currentRunId: r.runId, before: new Date() });
    await db.update(issues).set({ conversationSessionGeneration: 3 }).where(eq(issues.id, r.issueId));
    expect(await capture()).toBeNull();
    const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "new_generation", storage: r.storage } });
    expect((await loader(undefined, async () => ({ bytes: session(), source: "same_sandbox" }))) ?? "").not.toContain("unposted report");
    await db.update(issues).set({ conversationSessionGeneration: 2, responsibleUserId: "another-person" }).where(eq(issues.id, r.issueId));
    expect(await capture()).toBeNull();
    await db.update(issues).set({ assigneeAgentId: null, conversationAgentId: null, conversationUserId: null, conversationState: null }).where(eq(issues.id, r.issueId));
    expect((await loader(undefined, async () => ({ bytes: session(), source: "same_sandbox" }))) ?? "").not.toContain("unposted report");
  });
  it("rechecks private-chat authority after the final notice write, using a real database trigger", async () => {
    const r = await row(true);
    await db.execute(sql`create function previous_session_notice_generation_change() returns trigger language plpgsql as $$
      begin
        if NEW.issue_id::text = TG_ARGV[0] then
          update issues set conversation_session_generation = conversation_session_generation + 1 where id = NEW.issue_id;
        end if;
        return NEW;
      end; $$`);
    try {
      await db.execute(sql.raw(`create trigger previous_session_notice_generation_change_trigger after insert on issue_comments
        for each row execute function previous_session_notice_generation_change('${r.issueId}')`));
      const text = await createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
        previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "fresh", storage: r.storage } })(undefined,
        async () => ({ bytes: await r.api.readPreviousPiSessionFile(r.path), source: "same_sandbox" }));
      const [issue] = await db.select().from(issues).where(eq(issues.id, r.issueId));
      expect(issue.conversationSessionGeneration).toBe(3);
      expect(text ?? "").not.toContain("unposted report");
      expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
    } finally {
      await db.execute(sql`drop trigger if exists previous_session_notice_generation_change_trigger on issue_comments`);
      await db.execute(sql`drop function previous_session_notice_generation_change()`);
    }
  });
  it("names an unavailable source without aborting the fresh run or inventing transcript", async () => {
    const r = await row();
    const text = await createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "server_fresh_continuation", storage: r.storage } })(undefined, async () => null);
    expect(text).toContain("previous_session_source_unavailable");
    expect(text).toContain('"kind":"previous_provider_session"');
    expect(text).not.toContain("unposted report");
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
  });
  it("names an incompatible historical launch input without guessing paths or silently losing the predecessor", async () => {
    const r = await row();
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: {
      ...r.execution, provider: { ...r.execution.provider, unknownRetiredField: "not authorized" },
    } } }).where(eq(heartbeatRuns.id, r.oldRunId));
    const descriptor = await r.api.capturePreviousProviderSession({ db, companyId, issueId: r.issueId, agentId,
      currentRunId: r.runId, before: new Date(), preferredRunId: r.oldRunId });
    expect(descriptor).toMatchObject({ sourceRunId: r.oldRunId, execution: null, unavailableReason: "previous_session_saved_input_incompatible" });
    const text = await createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: descriptor!, runId: r.runId, reason: "provider_started_fresh_without_recovery", storage: r.storage } })(undefined,
      async () => { throw new Error("must not read unvalidated source paths"); });
    expect(text).toContain('"kind":"previous_provider_session"');
    expect(text).toContain("previous_session_saved_input_incompatible");
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, r.issueId));
    expect(comments.filter(comment => comment.body.includes("previous_session_saved_input_incompatible"))).toHaveLength(1);
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
  });
  it("reads a digest-verified old-scope harness save read-only and rejects its corruption", async () => {
    const r = await row();
    const modulePath = "./native-session-executor.ts";
    const api = await import(/* @vite-ignore */ modulePath) as typeof import("./native-session-executor.js");
    const previousStateDir = process.env.PAPERCLIP_RUNNER_STATE_DIR;
    process.env.PAPERCLIP_RUNNER_STATE_DIR = join(directory, `state-${randomUUID()}`);
    try {
      const root = api.scopedRunnerdStateRoot(r.execution), backup = join(root, "failover-backups", "current");
      const provider = join(backup, "runner", "pi-sessions", hash(r.sessionId));
      await mkdir(provider, { recursive: true });
      const path = join(provider, "session.jsonl"), bytes = session();
      await writeFile(path, bytes, { mode: 0o600 });
      const manifest = api.buildNativeHarnessBackupManifest({ backupRoot: backup, execution: r.execution,
        runnerInstanceId: r.descriptor.runnerInstanceId!, sourceProviderLeaseId: "old-sandbox", completedAt: stamp,
        providerSessionIdentity: { providerSessionId: "provider-old", providerBackendSessionId: "backend-old", providerSessionIdentity: null } });
      await writeFile(join(backup, "manifest.json"), JSON.stringify(manifest));
      // A8: a kept normalized id can now point to a replacement provider file.
      // Real files, not a transport mock: that live file must not be handed as old.
      const live = join(root, "runner", "pi-sessions", hash(r.sessionId));
      await mkdir(live, { recursive: true });
      await writeFile(join(live, "session.jsonl"), session("NEW_PROVIDER_FILE_NOT_THE_PREDECESSOR"), { mode: 0o400 });
      await mkdir(join(root, "control-plane"), { recursive: true });
      await writeFile(join(root, "control-plane", "control-plane-state.json"), JSON.stringify({ identity: {
        runnerInstanceId: r.descriptor.runnerInstanceId, normalizedSessionId: r.sessionId,
      } }));
      const found = await api.readPreviousProviderSessionSource({ db, source: r.descriptor, execution: r.execution });
      expect(found?.source).toBe("verified_harness_save");
      expect(found?.bytes).toEqual(bytes);
      expect(found?.bytes.toString()).not.toContain("NEW_PROVIDER_FILE_NOT_THE_PREDECESSOR");
      expect(hash(await readFile(path))).toBe(hash(bytes));
      await writeFile(path, session("corrupted"));
      expect(await api.readPreviousProviderSessionSource({ db, source: r.descriptor, execution: r.execution })).toBeNull();
      expect(await readFile(path)).toEqual(session("corrupted"));
    } finally {
      if (previousStateDir === undefined) delete process.env.PAPERCLIP_RUNNER_STATE_DIR;
      else process.env.PAPERCLIP_RUNNER_STATE_DIR = previousStateDir;
    }
  });
  it("refuses encrypted registry AND output-secret hits from an older contributing run", async () => {
    const r = await row();
    const oldKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = join(directory, "fixture-only-master.key");
    try {
      const older = randomUUID();
      await db.insert(heartbeatRuns).values({ id: older, companyId, agentId, nativeIssueId: r.issueId, nativeSessionId: r.sessionId, contextSnapshot: { issueId: r.issueId } });
      const registrySecret = "fixture-only-registry-value", outputSecret = "fixture-only-output-value";
      await createRunSecretRedactionRegistry(db).register(companyId, older, registrySecret);
      await createRunOutputSecretStore(db).registerAll(companyId, older, [outputSecret]);
      for (const value of [registrySecret, outputSecret]) {
        const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
          previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "fresh", storage: r.storage } });
        const text = await loader(undefined, async () => ({ bytes: session(value), source: "same_sandbox" }));
        expect(text).toContain("previous_session_secret_registry_hit");
        expect(text).not.toContain(value);
      }
      expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
    } finally {
      if (oldKeyFile === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
      else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = oldKeyFile;
    }
  });
  it("refuses delivery and attachment creation on a known-key hit", async () => {
    const r = await row();
    const text = await createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "fresh", storage: r.storage } })(undefined,
      async () => ({ bytes: session("sk-proj-" + "y".repeat(48)), source: "same_sandbox" }));
    expect(text).toContain("previous_session_secret_known_key");
    expect(text).not.toContain("yyyyyyyy");
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
  });
});
