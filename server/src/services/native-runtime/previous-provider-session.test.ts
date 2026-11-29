import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, readFile, writeFile, rm, mkdir } from "node:fs/promises";
import { hostname, tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agents, assets, chatActions, chatConversations, chatEndpoints, chatExternalPrincipals, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints, toolApplications, toolConnections } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeHarnessBackupManifest, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { buildNativeExecutionWithCheckpoint, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { buildNativeSessionHandoff, createNativeSessionHandoffLoader, renderNativeSessionHandoff } from "./native-session-handoff.js";
import { commandTextBytes } from "./native-turn-budget.js";
import { executeNativeSession, type NativeSession, type NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { captureLegacyDurablePrpCheckpoint, DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, nativeRunnerCheckpointWriter } from "./native-runner-checkpoint.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { createNativeControllerRecovery } from "./native-controller-recovery.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { resolveAndRetainRunTrustPreset } from "../run-trust-preset.js";
import type { FreshSessionHandoffLoader, PreviousSessionReader } from "./previous-provider-session.js";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createNativeRunTrace } from "./native-run-trace.js";
import { environmentStartupReuse, emitStartupReuse } from "@paperclipai/adapter-utils/startup-reuse";
import { createHeartbeatRunOutput } from "../heartbeat/run-output.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "../heartbeat/run-lifecycle.js";
import { createDurableRunLogStore } from "../run-log-store.js";
import { createAgentIdentityRedactor } from "../agent-identity-redaction.js";
import type { AdapterRuntimeEvent } from "../../adapters/index.js";

// Runtime-loaded since the first handover build. The repair regressions run
// against ac0a4525 with this module present: their red is a safety assertion,
// not the first builder's earlier absent-module failure.
const modulePath = "./previous-provider-session.ts";
const load = () => import(/* @vite-ignore */ modulePath) as Promise<typeof import("./previous-provider-session.js")>;
const hash = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");
const stamp = "2026-11-28T23:00:00.000Z";
function session(extra = "tool result", repetitions = 1, providerId = "provider-old") {
  const entries: Record<string, unknown>[] = [{ type: "session", version: 3, id: providerId, timestamp: stamp }];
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
beforeAll(async () => { directory = await mkdtemp(join(tmpdir(), "previous-session-")); vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(directory, "runner-state")); });
afterAll(async () => { vi.unstubAllEnvs(); await rm(directory, { recursive: true, force: true }); });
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
  async function row(chat = false, captureInitial = true) {
    const api = await load();
    const issueId = randomUUID(), oldRunId = randomUUID(), runId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID(), person = `person-${randomUUID()}`;
    await db.insert(issues).values({ id: issueId, companyId, title: "Finish draft", assigneeAgentId: agentId, status: "in_progress",
      ...(chat ? { conversationAgentId: agentId, conversationUserId: person, conversationState: "active", responsibleUserId: person, conversationSessionGeneration: 2 } : {}) });
    const savedProviderId = `fixture-saved-provider-${runId}`;
    const execution = buildNativeExecutionInput({ companyId, agentId, runId: oldRunId, normalizedSessionId: sessionId, provider: "pi_rpc",
      issue: { id: issueId, identifier: "PST-1", title: "Finish draft", description: null, workMode: "standard" }, taskPrompt: "Finish draft",
      workspace: { id: randomUUID(), cwd: directory, repoUrl: null, repoRef: null, branchName: null }, runtimeContext: nativeRuntimeContextFixture(),
      completionContract: { id: randomUUID(), sha256: "a".repeat(64), schemaVersion: "paperclip.run-result.v1", contract: {
        revision: "1", objective: "Finish draft", criteria: [{ id: "objective", requirement: "Finish draft" }],
      } } });
    await db.insert(heartbeatRuns).values({ id: oldRunId, companyId, agentId, runtimeMode: "native", status: "failed", nativeIssueId: issueId,
      nativeSessionId: sessionId, runnerInstanceId, sessionIdAfter: savedProviderId, responsibleUserId: chat ? person : null,
      createdAt: new Date("2026-11-28T22:00:00Z"), finishedAt: new Date(stamp),
      contextSnapshot: { issueId, executionPolicy: { trustPreset: "standard" }, ...(chat ? { conversationSessionGeneration: 2 } : {}) }, runnerProfileJson: { nativeExecutionInput: execution } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, status: "running", responsibleUserId: chat ? person : null });
    // The legacy carrier/renderer controls below inject a trusted reader. Give
    // capture a real verified generation first; production pin-byte equality is
    // exercised separately by previous-provider-session-pin + real heartbeat.
    const backup = join(scopedRunnerdStateRoot(execution), "failover-backups", "current");
    const savedPath = join(backup, "runner", "pi-sessions", hash(sessionId), "session.jsonl");
    await mkdir(dirname(savedPath), { recursive: true, mode: 0o700 });
    await writeFile(savedPath, session("tool result", 1, savedProviderId), { mode: 0o600 });
    const manifest = buildNativeHarnessBackupManifest({ backupRoot: backup, execution, runnerInstanceId,
      providerSessionIdentity: { providerSessionId: savedProviderId }, sourceProviderLeaseId: "fixture", completedAt: stamp });
    await writeFile(join(backup, "manifest.json"), JSON.stringify(manifest), { mode: 0o600 });
    const descriptor = captureInitial ? await api.capturePreviousProviderSession({ db, companyId, issueId, agentId, currentRunId: runId, before: new Date(), preferredRunId: oldRunId }) : null;
    if (captureInitial) {
      expect(descriptor).toMatchObject({ sourceRunId: oldRunId, normalizedSessionId: sessionId });
      const [pinnedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(pinnedRun.runnerProfileJson?.previousProviderSessionPin, "base fixture must establish a real first pin before later mutations").toMatchObject({ status: "pinned" });
    }
    const path = await fixture();
    const storage = createStorageService(createLocalDiskStorageProvider(join(directory, "storage")));
    return { api, descriptor: descriptor!, issueId, oldRunId, runId, sessionId, savedProviderId, execution, path, storage };
  }
  async function recordFreshFirstInput(r: Awaited<ReturnType<typeof row>>, loader: FreshSessionHandoffLoader, reader: PreviousSessionReader,
    preparation: Pick<Parameters<typeof executeNativeSession>[0], "prepareWakeAttachmentPrompt" | "getFirstTurnQueuedInput"> = {}, lostProvider = false) {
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
      ...(lostProvider ? { async recoverSession() { return { recovered: false as const, resumeStateUnavailable: true,
        reason: "RAW_PROVIDER_PAYLOAD_MUST_NOT_REACH_NOTICE" }; } } : {}),
    };
    if (lostProvider) await db.update(heartbeatRuns).set({ runnerProfileJson: { sessionCheckpoint: {
      ...await session.snapshot(), identity, providerRecoveryPolicy: "allow_replacement_after_resume_failure",
    } } }).where(eq(heartbeatRuns.id, r.runId));
    const controlPlane = new PaperclipControlPlanePort(db, { ...identity, sourceInstanceId: runnerInstanceId,
      controlPlaneSourceInstanceId: controlPlaneInstanceId, completionContractId: execution.completionContract.id,
      completionContractSha256: execution.completionContract.sha256 });
    await expect(executeNativeSession({ input: execution, backend, controlPlane, runnerInstanceId, controlPlaneInstanceId,
      getFreshSessionHandoff: async cause => {
        if (loader.loadParts) return loader.loadParts(undefined, reader, cause);
        const text = await loader(undefined, reader, cause);
        const validate = (loader as FreshSessionHandoffLoader & { isAuthorized?: () => Promise<boolean> }).isAuthorized;
        return text && validate ? { text, validate } : text;
      }, ...preparation, requireSessionCloseBeforeReturn: true })).rejects.toThrow("recorded-first-provider-input");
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
  // F3-1: port Astra's a8_current_nonwriter_self_inventory, including both alias controls.
  // Real DB regression requested by the fix4 brief; no new unit-test seam.
  async function a8Row(chat: boolean, legacyAlias = false) {
    const r = await row(chat), providerId = `old-file-${r.runId}`;
    const execution = { ...r.execution, binding: { ...r.execution.binding, runId: r.runId } };
    await db.update(heartbeatRuns).set({ sessionIdBefore: null, sessionIdAfter: legacyAlias ? r.sessionId : null,
      runnerProfileJson: { nativeExecutionInput: r.execution, sessionCheckpoint: { providerSessionId: providerId } },
    }).where(eq(heartbeatRuns.id, r.oldRunId));
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeSessionId: r.sessionId, sessionIdBefore: r.sessionId,
      contextSnapshot: { issueId: r.issueId, ...(chat ? { conversationSessionGeneration: 2 } : {}) },
      runnerProfileJson: { nativeExecutionInput: execution },
    }).where(eq(heartbeatRuns.id, r.runId));
    const reader: PreviousSessionReader = async () => ({ bytes: session("A8_UNRESOLVED_SOURCE_MARKER", 1, providerId), source: "same_sandbox" });
    const handoff = { descriptor: r.descriptor, runId: r.runId, reason: "provider_state_unavailable", storage: r.storage };
    const deliver = () => r.api.buildPreviousProviderSessionHandoff({ db, handoff, maxBytes: 48_000, reader });
    return { ...r, execution, providerId, reader, handoff, deliver };
  }
  async function carriedBody(r: Awaited<ReturnType<typeof a8Row>>, packet: string | null) {
    const attachments = await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId));
    if (!attachments[0]) return packet ?? "";
    const [asset] = await db.select().from(assets).where(eq(assets.id, attachments[0].assetId));
    const object = await r.storage.getObject(companyId, asset.objectKey), chunks: Buffer[] = [];
    for await (const chunk of object.stream) chunks.push(Buffer.from(chunk));
    return Buffer.concat(chunks).toString();
  }
  it.each([false, true].flatMap(chat => [false, true].map(legacyAlias => ({ chat, legacyAlias }))))(
    "fix4 F3-1 public A8 current nonwriter carries, chat=$chat sourceLegacyNormalizedAlias=$legacyAlias", async ({ chat, legacyAlias }) => {
      const r = await a8Row(chat, legacyAlias), packet = await r.deliver();
      console.log("FIX4_A8_PUBLIC", JSON.stringify({ chat, sourceLegacyNormalizedAlias: legacyAlias, currentRunId: r.runId,
        normalizedSessionId: r.sessionId, providerId: r.providerId, packet, body: await carriedBody(r, packet) }));
      expect(packet).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
      expect(packet).not.toContain("previous_session_provenance_unavailable");
      expect(await carriedBody(r, packet)).toContain("A8_UNRESOLVED_SOURCE_MARKER");
    });
  it.each([false, true].flatMap(chat => ["provider_event", "turn_event", "process", "work_receipt", "active_checkpoint", "controller_recovery",
    "foreign_task", "unknown_binding", "unknown_checkpoint", "foreign_checkpoint", "own_checkpoint_with_work", "dangling", "exact_old_file_quarantined"].map(evidence => ({ chat, evidence }))))(
    "fix4 F3-1 refuses current real/foreign/unknown contributor $evidence, chat=$chat", async ({ chat, evidence }) => {
      const r = await a8Row(chat);
      if (["provider_event", "turn_event", "own_checkpoint_with_work"].includes(evidence)) await db.insert(heartbeatRunEvents).values({ companyId,
        runId: r.runId, agentId, seq: 1, eventType: evidence === "turn_event" ? "turn.started" : "provider.event" });
      if (evidence === "process") await db.update(heartbeatRuns).set({ processPid: 1234 }).where(eq(heartbeatRuns.id, r.runId));
      if (evidence === "work_receipt") await db.update(heartbeatRuns).set({ resultJson: { executionRecovery: { providerWorkStarted: true } } }).where(eq(heartbeatRuns.id, r.runId));
      const profile = { nativeExecutionInput: evidence === "foreign_task" ? { ...r.execution, binding: { ...r.execution.binding, issueId: randomUUID() } } : r.execution,
        ...(evidence === "active_checkpoint" ? { sessionCheckpoint: { activeTurnId: "prior-provider-turn" } } : {}),
        ...(evidence === "unknown_checkpoint" ? { sessionCheckpoint: { providerSessionId: "unattributed-other-file" } } : {}),
        ...(["foreign_checkpoint", "own_checkpoint_with_work"].includes(evidence) ? { sessionCheckpoint: { providerSessionId: "unattributed-other-file",
          identity: { companyId, agentId, issueId: r.issueId, sessionId: r.sessionId, runId: evidence === "foreign_checkpoint" ? r.oldRunId : r.runId } } } : {}),
        ...(evidence === "controller_recovery" ? { nativeControllerRecovery: { schema: "paperclip.native-controller-recovery.v1" } } : {}),
        ...(evidence === "dangling" ? { lineage: { runId: randomUUID() } } : {}),
        ...(evidence === "exact_old_file_quarantined" ? { sessionCheckpoint: { providerSessionId: r.providerId } } : {}),
      };
      if (["active_checkpoint", "unknown_checkpoint", "foreign_checkpoint", "own_checkpoint_with_work", "controller_recovery", "foreign_task", "dangling", "exact_old_file_quarantined"].includes(evidence))
        await db.update(heartbeatRuns).set({ runnerProfileJson: profile }).where(eq(heartbeatRuns.id, r.runId));
      if (evidence === "unknown_binding") await db.update(heartbeatRuns).set({ runnerProfileJson: {} }).where(eq(heartbeatRuns.id, r.runId));
      if (evidence === "exact_old_file_quarantined") await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: r.issueId,
        ...(chat ? { conversationSessionGeneration: 2 } : {}), executionPolicy: { trustPreset: "low_trust_review", authorizationPolicy: {
          trustPreset: "low_trust_review", trustBoundary: { mode: "low_trust_review", companyId, issueIds: [r.issueId] } } },
      } }).where(eq(heartbeatRuns.id, r.runId));
      const packet = await r.deliver();
      expect(packet).toContain(evidence === "exact_old_file_quarantined" ? "previous_session_historical_output_quarantined" : "previous_session_provenance_unavailable");
      expect(packet).not.toContain("A8_UNRESOLVED_SOURCE_MARKER");
      expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
    });
  it.each([false, true])("fix4 F3-1 also classifies a genuine unused native bootstrap, chat=%s", async chat => {
    const r = await a8Row(chat), bootstrapId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: bootstrapId, companyId, agentId, nativeIssueId: r.issueId, nativeSessionId: r.sessionId,
      runtimeMode: "native", status: "failed", responsibleUserId: r.descriptor.responsibleUserId,
      contextSnapshot: { issueId: r.issueId, ...(chat ? { conversationSessionGeneration: 2 } : {}) },
      runnerProfileJson: { nativeExecutionInput: { ...r.execution, binding: { ...r.execution.binding, runId: bootstrapId } } } });
    expect(await r.deliver()).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
  });
  it.each([false, true])("fix4 F3-1 kept-N replacement reaches the recording provider with its saved question, chat=%s", async chat => {
    const r = await a8Row(chat), question = `A8_STILL_OWED_QUESTION_${r.runId}`;
    await db.insert(issueComments).values({ companyId, issueId: r.issueId, authorUserId: "person", body: question, createdAt: new Date(30_000) });
    const runnerInstanceId = randomUUID(), controlPlaneInstanceId = randomUUID();
    await db.update(heartbeatRuns).set({ runnerInstanceId, completionContractId: r.execution.completionContract.id,
      completionContractSha256: r.execution.completionContract.sha256 }).where(eq(heartbeatRuns.id, r.runId));
    const identity = { companyId, agentId, issueId: r.issueId, runId: r.runId, sessionId: r.sessionId };
    const capabilities = { resume: false, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    let firstInput: { task: { prompt: string } } | undefined, replacementOpened = false;
    const provider: NativeSession = { identity: () => identity, capabilities: async () => capabilities, async *events() {},
      async startTurn(turn) { firstInput = JSON.parse(turn.message.text); throw new Error("recorded-A8-first-input"); },
      async result() { return null; }, async close() {},
      async snapshot() { return { backendKind: "remote", sessionId: "a8-new-driver", identity, providerSessionId: "a8-new-provider",
        cursor: null, activeTurnId: null, pendingRuntimeRequests: [], lineage: [] }; } };
    const backend: NativeSessionBackend = { async descriptor() { return { kind: "remote", name: "A8-recorder", version: "1", capabilities,
      runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }; },
      async recoverSession() { return { recovered: false, resumeStateUnavailable: true }; },
      async openSession() { throw new Error("A8 must use replacement"); },
      async openReplacementSession() { replacementOpened = true; return provider; } };
    const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(), previousProviderSession: r.handoff });
    const controlPlane = new PaperclipControlPlanePort(db, { ...identity, sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: controlPlaneInstanceId,
      completionContractId: r.execution.completionContract.id, completionContractSha256: r.execution.completionContract.sha256 });
    await expect(executeNativeSession({ input: r.execution, backend, controlPlane, runnerInstanceId, controlPlaneInstanceId,
      persistedSession: { ...await provider.snapshot(), sessionId: "a8-inherited-driver", providerSessionId: r.providerId,
        providerRecoveryPolicy: "allow_replacement_after_resume_failure" },
      getFreshSessionHandoff: cause => loader.loadParts!(48_000, r.reader, cause), requireSessionCloseBeforeReturn: true,
    })).rejects.toThrow("recorded-A8-first-input");
    expect(replacementOpened).toBe(true);
    expect(firstInput!.task.prompt).toContain(question);
    expect(firstInput!.task.prompt).toContain("Finish draft");
    expect(firstInput!.task.prompt).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
    expect(await carriedBody(r, firstInput!.task.prompt)).toContain("A8_UNRESOLVED_SOURCE_MARKER");
    const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, r.runId));
    expect(current.nativeSessionId).toBe(r.sessionId);
    console.log("FIX4_A8_RECORDING", JSON.stringify({ chat, replacementOpened, currentRunId: r.runId,
      oldNormalizedSessionId: r.sessionId, currentNormalizedSessionId: current.nativeSessionId,
      question, firstInput, body: await carriedBody(r, firstInput!.task.prompt) }));
  });

  // fix5 / F4-1: the handover reads the row AFTER dispatch, admission and
  // replacement checkpointing. These cells are additive: fix4 is unchanged.
  const fix5OriginalMasterKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY;
  afterAll(() => {
    if (fix5OriginalMasterKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY = fix5OriginalMasterKey;
  });
  async function fix5Controller(r: Awaited<ReturnType<typeof a8Row>>, runnerInstanceId = randomUUID(), providerId = `new-provider-${r.runId}`,
    owner = { companyId, issueId: r.issueId, runId: r.runId, authorityRunId: r.runId, bootId: randomUUID(), generation: 1, leaseOwner: randomUUID() }) {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("base64");
    await db.insert(nativeRunFinalizations).values({ companyId, issueId: r.issueId, runId: r.runId, phase: "observed",
      controllerBootId: owner.bootId, controllerGeneration: 1, controllerPid: process.pid, leaseOwner: owner.leaseOwner,
      leaseExpiresAt: new Date(Date.now() + 600_000) }).onConflictDoNothing();
    await db.update(heartbeatRuns).set({ runnerInstanceId, processPid: 4242, processGroupId: 4242,
      processStartedAt: new Date(stamp) }).where(eq(heartbeatRuns.id, r.runId));
    const identity = { runId: r.runId, runnerInstanceId, normalizedSessionId: r.sessionId,
      environmentLeaseId: randomUUID(), turnId: randomUUID(), itemId: randomUUID() };
    const artifact = { version: "fix5-journal-fixture", digest: `sha256:${"a".repeat(64)}` };
    const core = new DurablePrpControlPlane({ stateDirectory: join(directory, randomUUID()), identity,
      expectedRunnerVersion: artifact.version, expectedRunnerDigest: artifact.digest });
    try {
      core.queueCommand("run.prepare", { provider: { provider: "pi_rpc", command: "fixture" }, authorizedTools: {} });
      core.queueCommand("session.open", { reuse: "same_session" });
      const state = structuredClone(core.store.state);
      state.connectionCount = 1;
      // The actual runner's open_session emits these three pre-turn events.
      state.committedEvents = ["session.started", "session.capabilities.updated", "session.goal.snapshot"].map((eventType, index) => {
        const event = { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: runnerInstanceId,
          sourceEventId: randomUUID(), sourceSeq: index + 1, runId: r.runId, normalizedSessionId: r.sessionId,
          turnId: identity.turnId, itemId: identity.itemId, eventType, priority: 0 as const, emittedAt: stamp,
          payload: eventType === "session.started" ? { providerSessionId: providerId, processId: 4242 } : {} };
        return { sourceSeq: event.sourceSeq, sourceEventId: event.sourceEventId, eventType, priority: event.priority,
          envelope: { kind: "event", ...identity, payload: event }, deliveryCount: 1, logicalEffectCount: 1 };
      });
      state.ackedSourceSeq = state.committedEvents.length;
      for (const command of state.commands) {
        command.status = "completed";
        command.result = { commandId: command.commandId, controllerSeq: command.controllerSeq, commandType: command.type, status: "completed",
          result: command.type === "session.open" ? { status: "started", providerSessionId: providerId, processId: 4242 } : {} } as typeof command.result;
      }
      const checkpoint = captureLegacyDurablePrpCheckpoint(JSON.stringify(state), identity, artifact);
      const write = nativeRunnerCheckpointWriter(db, owner);
      await write(checkpoint);
      return { owner, identity, checkpoint, write };
    } finally { await core.stop(); }
  }
  async function fix5ReplacementRow(chat: boolean, legacyAlias = false) {
    const r = await a8Row(chat, legacyAlias);
    const identity = { companyId, agentId, issueId: r.issueId, runId: r.runId, sessionId: r.sessionId };
    const replacement = { backendKind: "remote" as const, sessionId: `new-driver-${r.runId}`, providerSessionId: `new-provider-${r.runId}`,
      identity, cursor: null, activeTurnId: null, pendingRuntimeRequests: [], lineage: [] };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: r.execution, sessionCheckpoint: replacement },
      sessionIdAfter: replacement.providerSessionId }).where(eq(heartbeatRuns.id, r.runId));
    const controller = await fix5Controller(r);
    return { ...r, identity, replacement, controller };
  }
  it.each([false, true].flatMap(chat => [false, true].flatMap(legacyAlias =>
    ["handedOffAt", "process_start_requested", "replacement_checkpoint"].map(mark => ({ chat, legacyAlias, mark })))))(
    "fix5 F4-1 carries the dispatched A8 row, chat=$chat alias=$legacyAlias mark=$mark", async ({ chat, legacyAlias, mark }) => {
      const r = await fix5ReplacementRow(chat, legacyAlias);
      if (mark === "handedOffAt") await db.update(heartbeatRuns).set({ usageJson: { budgetDispatch: { reservationId: randomUUID(),
        recoveryLeaseOwner: null, admittedAt: stamp, handedOffAt: stamp } } }).where(eq(heartbeatRuns.id, r.runId));
      if (mark === "process_start_requested") await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: r.runId,
        seq: 1, eventType: "native.process_start_requested" });
      if (mark === "replacement_checkpoint") {
        const controller = r.controller;
        await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({
          nativeControllerRecovery: createNativeControllerRecovery(r.replacement, { configDigest: `sha256:${"b".repeat(64)}`, processConfigDigest: null },
            { runId: r.runId, runnerInstanceId: controller.identity.runnerInstanceId, normalizedSessionId: r.sessionId }),
        })}::jsonb` }).where(eq(heartbeatRuns.id, r.runId));
      }
      const packet = await r.deliver();
      console.log("FIX5_PUBLIC", JSON.stringify({ chat, legacyAlias, mark, runId: r.runId, packet, body: await carriedBody(r, packet) }));
      expect(packet).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
      expect(await carriedBody(r, packet)).toContain("A8_UNRESOLVED_SOURCE_MARKER");
    });
  it.each([false, true].flatMap(chat => ["session.resumed", "session.reconciled", "turn.started", "item.completed", "checkpoint_P"].map(touch => ({ chat, touch })) ))(
    "fix5 F4-1 refuses P touched before replacement, chat=$chat touch=$touch", async ({ chat, touch }) => {
      const r = await fix5ReplacementRow(chat);
      if (touch === "checkpoint_P") await db.update(heartbeatRuns).set({ runnerProfileJson: {
        nativeExecutionInput: r.execution, sessionCheckpoint: { ...r.replacement, providerSessionId: r.providerId },
      } }).where(eq(heartbeatRuns.id, r.runId));
      else await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: r.runId, seq: 1, eventType: touch,
        payload: { prpEvent: { eventType: touch, runId: r.runId, normalizedSessionId: r.sessionId,
          payload: { providerSessionId: r.providerId } } } });
      if (touch === "checkpoint_P") await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: r.issueId,
        ...(chat ? { conversationSessionGeneration: 2 } : {}), executionPolicy: { trustPreset: "low_trust_review", authorizationPolicy: {
          trustPreset: "low_trust_review", trustBoundary: { mode: "low_trust_review", companyId, issueIds: [r.issueId] } } },
      } }).where(eq(heartbeatRuns.id, r.runId));
      const packet = await r.deliver();
      expect(packet).toContain(touch === "checkpoint_P" ? "previous_session_historical_output_quarantined" : "previous_session_provenance_unavailable");
      expect(packet).not.toContain("A8_UNRESOLVED_SOURCE_MARKER");
      expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
    });
  // fix6 probe overlay (artifact only): real emitters -> actual adapter callback
  // -> lifecycle appendRunEvent -> real PostgreSQL. No recorder below the sink.
  async function fix6Row(chat: boolean) {
    const r = await fix5ReplacementRow(chat);
    await db.update(heartbeatRuns).set({ usageJson: { budgetDispatch: { reservationId: randomUUID(),
      recoveryLeaseOwner: null, admittedAt: stamp, handedOffAt: stamp } },
      runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({
        nativeControllerRecovery: createNativeControllerRecovery(r.replacement, { configDigest: `sha256:${"b".repeat(64)}`, processConfigDigest: null },
          { runId: r.runId, runnerInstanceId: r.controller.identity.runnerInstanceId, normalizedSessionId: r.sessionId }),
      })}::jsonb` }).where(eq(heartbeatRuns.id, r.runId));
    const getCurrentUserRedactionOptions = async () => ({ enabled: false });
    // Only this dependency is used by appendRunEvent; all its persistence,
    // bounding, sanitization and projection code is production, not replaced.
    const lifecycle = createHeartbeatLifecycle(db, { getCurrentUserRedactionOptions } as HeartbeatLifecycleDependencies);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, r.runId));
    const runLogStore = createDurableRunLogStore({ basePath: join(directory, "fix6-run-logs") });
    const output = createHeartbeatRunOutput(db, { run, runId: r.runId, issueId: r.issueId, runLogStore,
      identityRedactor: createAgentIdentityRedactor(), secretKeys: new Set(),
      appendRunEvent: lifecycle.appendRunEvent, getCurrentUserRedactionOptions });
    const handlers = await output.begin(run);
    const onEvent = handlers.onAdapterEvent;
    await onEvent({ eventType: "native.process_start_requested", stream: "system", level: "info" });
    const reader: PreviousSessionReader = async () => ({ bytes: session("A8_UNRESOLVED_SOURCE_MARKER", 1, r.providerId),
      source: "verified_harness_save", provenance: { scopeDigest: hash(r.providerId),
        manifest: { normalizedSessionId: r.sessionId, providerSessionIdentity: { providerSessionId: r.providerId }, settledTurn: { runId: r.oldRunId } } } });
    const deliver = () => r.api.buildPreviousProviderSessionHandoff({ db, handoff: r.handoff, maxBytes: 48_000, reader });
    return { ...r, onEvent, deliver, async finish() { if (output.handle) await runLogStore.finalize(output.handle); } };
  }
  async function fix6Span(r: Awaited<ReturnType<typeof fix6Row>>, name: string, attributes?: Record<string, string | number | boolean>,
    transform: (event: AdapterRuntimeEvent) => AdapterRuntimeEvent = event => event) {
    const trace = createNativeRunTrace({ runId: r.runId, startedAtMs: 1_000, onEvent: event => r.onEvent(transform(event)) });
    await trace.record({ name, startedAtMs: 1_001, endedAtMs: 1_002, attributes });
    // record is awaited. finish is not required and would add a root diagnostic.
  }
  it.each([false, true].flatMap(chat => ["task.prepare", "provider.session.continuity_break", "environment.created", "environment.resumed"].map(kind => ({ chat, kind })) ))(
    "fix6 F5-1 real_host carries chat=$chat kind=$kind", async ({ chat, kind }) => {
      const r = await fix6Row(chat);
      try {
        if (kind.startsWith("environment.")) await emitStartupReuse(r.onEvent, "environment", environmentStartupReuse({ kind: "remote", transport: "sandbox",
          sandboxLeaseAcquisition: { outcome: kind.slice("environment.".length) } }));
        else await fix6Span(r, kind, kind === "provider.session.continuity_break"
          ? { previousProviderSessionId: r.providerId, providerSessionId: r.replacement.providerSessionId, reason: "provider_state_unavailable" } : undefined);
        const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, r.runId));
        expect(events).toHaveLength(2);
        expect(events[1].sourceEventId).toBeNull();
        expect(JSON.stringify(events[1].payload)).not.toContain(r.providerId);
        const packet = await r.deliver(), body = await carriedBody(r, packet);
        console.log("FIX6_CELL", JSON.stringify({ chat, kind, expected: "carries", runId: r.runId, oldRunId: r.oldRunId,
          events, packet, body }));
        expect(packet).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
        expect(packet).not.toContain("previous_session_provenance_unavailable");
        expect(body).toContain("A8_UNRESOLVED_SOURCE_MARKER");
      } finally { await r.finish(); }
    });
  it.each([false, true].flatMap(chat => ["key_names_P", "key_contains_P", "host_row_names_P", "host_type_with_prpEvent",
    "host_type_with_sourceEventId", "unknown_run_type", "malformed_span", "wrong_span_schema", "extra_span_field", "malformed_reuse",
    "untyped_event", "unknown_unprefixed_type", "unknown_native_type", "excess_span_attributes", "admission_prpEvent", "admission_sourceEventId"].map(kind => ({ chat, kind })) ))(
    "fix6 never-OK refuses chat=$chat kind=$kind", async ({ chat, kind }) => {
      const r = await fix6Row(chat);
      try {
        if (kind === "key_names_P" || kind === "key_contains_P") await r.onEvent({ eventType: "harness.diagnostic", payload: {
          prpEvent: { eventType: "harness.diagnostic", runId: r.runId, normalizedSessionId: r.sessionId,
            payload: { [kind === "key_names_P" ? r.providerId : `--session=${r.providerId}`]: true } } } });
        else if (kind === "malformed_reuse") await r.onEvent({ eventType: "run.startup.reuse", payload: { schema: "paperclip.startup-reuse.v1", layer: "environment" } });
        else if (kind === "unknown_run_type") await r.onEvent({ eventType: "run.unrecognized.provider_work", payload: { schema: "paperclip.run-performance-span.v1" } });
        else if (kind === "unknown_unprefixed_type" || kind === "unknown_native_type") await r.onEvent({
          eventType: kind === "unknown_native_type" ? "native.unrecognized.provider_work" : "unknown_provider_evidence", payload: {} });
        else if (kind === "admission_prpEvent" || kind === "admission_sourceEventId") await r.onEvent({ eventType: "native.process_identity_recorded",
          payload: kind === "admission_prpEvent" ? { prpEvent: null } : {} });
        else if (kind === "untyped_event") await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: r.runId, seq: 2, eventType: "", payload: {} });
        else await fix6Span(r, "task.prepare", kind === "host_row_names_P" ? { reason: r.providerId } : undefined, event => ({ ...event,
          payload: kind === "malformed_span" ? {} : { ...event.payload,
            ...(kind === "host_type_with_prpEvent" ? { prpEvent: null } : {}),
            ...(kind === "wrong_span_schema" ? { schema: "paperclip.provider-event.v1" } : {}),
            ...(kind === "extra_span_field" ? { providerEvidence: "opaque" } : {}),
            ...(kind === "excess_span_attributes" ? Object.fromEntries(["adapter", "anchor", "bytesTransferred", "diskTailBytes", "check", "inputBytes",
              "toolSchemaBytes", "toolCount", "contextReused", "tokenDataAvailable", "connectionOwner", "driver", "duration_ms", "eventKind", "harness",
              "identityPresent", "lifecycleMode"].map(key => [key, true])) : {}),
          } }));
        if (kind === "host_type_with_sourceEventId" || kind === "admission_sourceEventId") await db.update(heartbeatRunEvents).set({ sourceEventId: `provider-source-${randomUUID()}` })
          .where(and(eq(heartbeatRunEvents.runId, r.runId), eq(heartbeatRunEvents.eventType,
            kind === "admission_sourceEventId" ? "native.process_identity_recorded" : "run.performance.span")));
        const packet = await r.deliver();
        const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, r.runId));
        console.log("FIX6_CELL", JSON.stringify({ chat, kind, expected: "refuses", runId: r.runId, oldRunId: r.oldRunId, events, packet }));
        expect(packet).toContain("previous_session_provenance_unavailable");
        expect(packet).not.toContain("A8_UNRESOLVED_SOURCE_MARKER");
        expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
      } finally { await r.finish(); }
    });

  // fix5b: embedded old-file evidence vetoes either carrier; short entries
  // remain exact-only and cannot veto unrelated setup text.
  it.each([false, true])("fix5b contained_path_P refuses a diagnostic containing P's path, chat=%s", async chat => {
    const r = await fix5ReplacementRow(chat);
    const path = await fixture(session("A8_UNRESOLVED_SOURCE_MARKER", 1, r.providerId));
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: r.runId, seq: 1, eventType: "harness.diagnostic",
      payload: { prpEvent: { eventType: "harness.diagnostic", runId: r.runId, normalizedSessionId: r.sessionId,
        payload: { message: `Diagnostic mentioned ${path} while opening the replacement` } } } });
    const packet = await r.api.buildPreviousProviderSessionHandoff({ db, handoff: r.handoff, maxBytes: 48_000,
      reader: async () => ({ bytes: await r.api.readPreviousPiSessionFile(path), source: "same_sandbox",
        provenance: { scopeDigest: hash(path), filePaths: [path] } }) });
    expect(packet).toContain("previous_session_provenance_unavailable");
    expect(packet).not.toContain("A8_UNRESOLVED_SOURCE_MARKER");
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
  });
  it.each([false, true])("fix5b contained_id_in_command_P refuses an argument containing P's id, chat=%s", async chat => {
    const r = await fix5ReplacementRow(chat), controller = r.controller;
    const records = new Map(controller.checkpoint.records), preparing = JSON.parse(records.get("command:1")!);
    preparing.payload.provider.args = [`--session=${r.providerId}`];
    records.set("command:1", JSON.stringify(preparing));
    await controller.write({ ...controller.checkpoint, records,
      changedRecords: new Map([["command:1", records.get("command:1")!]]), reset: false });
    const packet = await r.deliver();
    expect(packet).toContain("previous_session_provenance_unavailable");
    expect(packet).not.toContain("A8_UNRESOLVED_SOURCE_MARKER");
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
  });
  it.each([false, true])("fix5b contained_short_entry accepts an unrelated value containing a short entry, chat=%s", async chat => {
    const r = await fix5ReplacementRow(chat), shortEntry = "tmp";
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: r.runId, seq: 1, eventType: "harness.diagnostic",
      payload: { prpEvent: { eventType: "harness.diagnostic", runId: r.runId, normalizedSessionId: r.sessionId,
        payload: { message: `Unrelated ${shortEntry}dir diagnostic` } } } });
    const packet = await r.api.buildPreviousProviderSessionHandoff({ db, handoff: r.handoff, maxBytes: 48_000,
      reader: async () => ({ bytes: session("A8_UNRESOLVED_SOURCE_MARKER", 1, r.providerId), source: "same_sandbox",
        provenance: { scopeDigest: hash(r.providerId), filePaths: [shortEntry] } }) });
    expect(packet).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
    expect(packet).not.toContain("previous_session_provenance_unavailable");
    expect(await carriedBody(r, packet)).toContain("A8_UNRESOLVED_SOURCE_MARKER");
  });
  it.each([false, true])("fix5 F4-1 accepts only NEW provider setup events, chat=%s", async chat => {
    const r = await fix5ReplacementRow(chat);
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: r.runId, seq: 1, eventType: "session.started",
      payload: { prpEvent: { eventType: "session.started", runId: r.runId, normalizedSessionId: r.sessionId,
        payload: { providerSessionId: r.replacement.providerSessionId } } } });
    expect(await r.deliver()).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
  });
  it.each([false, true])("fix5 F4-1 also rejects a P recovery event without a replacement checkpoint, chat=%s", async chat => {
    const r = await a8Row(chat);
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: r.runId, seq: 1, eventType: "session.reconciled",
      payload: { prpEvent: { eventType: "session.reconciled", runId: r.runId, normalizedSessionId: r.sessionId,
        payload: { providerSessionId: r.providerId } } } });
    const packet = await r.deliver();
    expect(packet).toContain("previous_session_provenance_unavailable");
    expect(packet).not.toContain("A8_UNRESOLVED_SOURCE_MARKER");
  });
  it.each([false, true].flatMap(chat => ["recovery_then_replacement", "cleared_journal_then_replacement", "later_generation_without_journal", "uncheckpointed_command_P", "unknown_command", "missing_part", "legacy_journal", "without_journal", "foreign_binding", "dangling_custody", "provider_work_receipt"].map(evidence => ({ chat, evidence })) ))(
    "fix5 F4-1 refuses unknown or earlier controller custody, chat=$chat evidence=$evidence", async ({ chat, evidence }) => {
      const r = await fix5ReplacementRow(chat);
      const controller = r.controller;
      if (["recovery_then_replacement", "cleared_journal_then_replacement"].includes(evidence)) {
        const touched = new Map(controller.checkpoint.records), recoveryOpen = JSON.parse(touched.get("command:2")!);
        recoveryOpen.result.result.providerSessionId = r.providerId;
        touched.set("command:2", JSON.stringify(recoveryOpen));
        const [prior] = await db.update(heartbeatRuns).set({ sessionIdAfter: r.providerId,
          runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({ sessionCheckpoint: { ...r.replacement, providerSessionId: r.providerId } })}::jsonb`,
        }).where(eq(heartbeatRuns.id, r.runId)).returning({ profile: heartbeatRuns.runnerProfileJson });
        console.log("FIX5_BEFORE_REPLACEMENT", JSON.stringify({ chat, runId: r.runId, profile: prior.profile }));
        await controller.write({ ...controller.checkpoint, records: touched, changedRecords: new Map([["command:2", touched.get("command:2")!]]), reset: false });
        // P was opened during recovery, but no P event reached the heartbeat
        // projection before replacement. The old controller generation is
        // replaced by a journal naming ONLY NEW: its barrier must survive.
        const records = new Map(controller.checkpoint.records);
        const opening = JSON.parse(records.get("command:2")!);
        opening.result.result.providerSessionId = r.replacement.providerSessionId;
        records.set("command:2", JSON.stringify(opening));
        if (evidence === "cleared_journal_then_replacement") await db.delete(nativeRunnerCheckpoints)
          .where(and(eq(nativeRunnerCheckpoints.companyId, companyId), eq(nativeRunnerCheckpoints.runId, r.runId)));
        await controller.write({ ...controller.checkpoint, records, changedRecords: records, reset: true });
        await db.update(heartbeatRuns).set({ sessionIdAfter: r.replacement.providerSessionId,
          runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({ sessionCheckpoint: r.replacement })}::jsonb`,
        }).where(eq(heartbeatRuns.id, r.runId));
        const finalJournal = await loadNativeRunnerCheckpoint(db, { companyId, issueId: r.issueId, runId: r.runId });
        expect(JSON.stringify([...finalJournal!.records])).not.toContain(r.providerId);
        const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, r.runId));
        expect(current.runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId: r.replacement.providerSessionId });
        console.log("FIX5_RECOVERY_THEN_REPLACEMENT", JSON.stringify({ chat, runId: r.runId, profile: current.runnerProfileJson,
          finalJournal: [...finalJournal!.records] }));
      }
      if (evidence === "later_generation_without_journal") {
        await db.delete(nativeRunnerCheckpoints).where(and(eq(nativeRunnerCheckpoints.companyId, companyId), eq(nativeRunnerCheckpoints.runId, r.runId)));
        await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'previousProviderSessionControllerHistory'` })
          .where(eq(heartbeatRuns.id, r.runId));
        await db.update(nativeRunFinalizations).set({ controllerGeneration: 2 }).where(eq(nativeRunFinalizations.runId, r.runId));
        await nativeRunnerCheckpointWriter(db, { ...controller.owner, generation: 2 })(controller.checkpoint);
      }
      if (["uncheckpointed_command_P", "unknown_command"].includes(evidence)) {
        const records = new Map(controller.checkpoint.records), opening = JSON.parse(records.get("command:2")!);
        opening.status = "pending"; opening.result = null;
        opening.payload = { providerSessionId: r.providerId };
        if (evidence === "unknown_command") opening.type = "future.provider.mutate";
        records.set("command:2", JSON.stringify(opening));
        await controller.write({ ...controller.checkpoint, records, changedRecords: new Map([["command:2", records.get("command:2")!]]), reset: false });
      }
      if (evidence === "missing_part") await db.delete(nativeRunnerCheckpoints).where(and(eq(nativeRunnerCheckpoints.companyId, companyId),
        eq(nativeRunnerCheckpoints.runId, r.runId), eq(nativeRunnerCheckpoints.part, "command:2")));
      if (evidence === "legacy_journal") await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'previousProviderSessionControllerHistory'` })
        .where(eq(heartbeatRuns.id, r.runId));
      if (evidence === "without_journal") {
        await db.delete(nativeRunnerCheckpoints).where(and(eq(nativeRunnerCheckpoints.companyId, companyId), eq(nativeRunnerCheckpoints.runId, r.runId)));
        await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'previousProviderSessionControllerHistory'`,
          usageJson: { budgetDispatch: { handedOffAt: stamp } } }).where(eq(heartbeatRuns.id, r.runId));
      }
      if (evidence === "foreign_binding") await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({
        nativeExecutionInput: { ...r.execution, binding: { ...r.execution.binding, issueId: randomUUID() } },
      })}::jsonb` }).where(eq(heartbeatRuns.id, r.runId));
      if (evidence === "dangling_custody") await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({
        unaccountedCustody: { runId: randomUUID() },
      })}::jsonb` }).where(eq(heartbeatRuns.id, r.runId));
      if (evidence === "provider_work_receipt") await db.update(heartbeatRuns).set({ resultJson: { executionRecovery: { providerWorkStarted: true } } })
        .where(eq(heartbeatRuns.id, r.runId));
      const packet = await r.deliver();
      expect(packet).toMatch(/previous_session_(provenance_unavailable|source_or_carrier_unavailable)/);
      expect(packet).not.toContain("A8_UNRESOLVED_SOURCE_MARKER");
      expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
    });
  it.each([false, true])("fix5 F4-1 recording replacement sees every mandatory admission fact, chat=%s", async chat => {
    const r = await a8Row(chat), question = `FIX5_STILL_OWED_${r.runId}`;
    await db.insert(issueComments).values({ companyId, issueId: r.issueId, authorUserId: "person", body: question, createdAt: new Date(30_000) });
    const runnerInstanceId = randomUUID(), controlPlaneInstanceId = randomUUID();
    await db.update(heartbeatRuns).set({ runnerInstanceId, completionContractId: r.execution.completionContract.id,
      completionContractSha256: r.execution.completionContract.sha256 }).where(eq(heartbeatRuns.id, r.runId));
    const identity = { companyId, agentId, issueId: r.issueId, runId: r.runId, sessionId: r.sessionId };
    const capabilities = { resume: false, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    let firstInput: { task: { prompt: string } } | undefined, replacementOpened = false;
    const owner = { companyId, issueId: r.issueId, runId: r.runId, authorityRunId: r.runId, bootId: randomUUID(), generation: 1, leaseOwner: randomUUID() };
    await db.insert(nativeRunFinalizations).values({ companyId, issueId: r.issueId, runId: r.runId, phase: "observed", controllerBootId: owner.bootId,
      controllerGeneration: 1, controllerPid: process.pid, leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 600_000) });
    const provider: NativeSession = { identity: () => identity, capabilities: async () => capabilities, async *events() {},
      async startTurn(turn) { firstInput = JSON.parse(turn.message.text); throw new Error("recorded-fix5-first-input"); },
      async result() { return null; }, async close() {},
      async snapshot() { return { backendKind: "remote", sessionId: `fix5-new-driver-${r.runId}`, identity,
        providerSessionId: `fix5-new-provider-${r.runId}`, cursor: null, activeTurnId: null, pendingRuntimeRequests: [], lineage: [] }; } };
    const backend: NativeSessionBackend = { async descriptor() { return { kind: "remote", name: "fix5-recorder", version: "1", capabilities,
      runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }; },
      async recoverSession() { return { recovered: false, resumeStateUnavailable: true }; },
      async openSession() { throw new Error("must use replacement"); },
      async openReplacementSession() { replacementOpened = true; await fix5Controller(r, runnerInstanceId, `fix5-new-provider-${r.runId}`, owner); return provider; } };
    const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(), previousProviderSession: r.handoff });
    const controlPlane = new PaperclipControlPlanePort(db, { ...identity, sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: controlPlaneInstanceId,
      completionContractId: r.execution.completionContract.id, completionContractSha256: r.execution.completionContract.sha256 },
      { nativeRecovery: { compatibility: { configDigest: `sha256:${"b".repeat(64)}`, processConfigDigest: null }, owner } });
    // Faithful persisted gate projection, NOT a claim to invoke the server gate:
    // its ownership-locked budgetDispatch claim commits before input.dispatch.
    await db.update(heartbeatRuns).set({ usageJson: { budgetDispatch: { reservationId: randomUUID(), recoveryLeaseOwner: null,
      admittedAt: stamp, handedOffAt: stamp } } }).where(eq(heartbeatRuns.id, r.runId));
    const inherited = { ...await provider.snapshot(), sessionId: "fix5-inherited-driver", providerSessionId: r.providerId,
      providerRecoveryPolicy: "allow_replacement_after_resume_failure" as const };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: r.execution, sessionCheckpoint: inherited } })
      .where(eq(heartbeatRuns.id, r.runId));
    await expect(executeNativeSession({ input: r.execution, backend, controlPlane, runnerInstanceId, controlPlaneInstanceId,
      persistedSession: inherited,
      onSessionAdmission: async () => { await appendHeartbeatRunEvent(db, { companyId, agentId, runId: r.runId,
        eventType: "native.process_start_requested", stream: "system", level: "info",
        message: "Native execution requested; prior local stop evidence no longer applies.",
        payload: { hostname: hostname(), providerAttempt: 1, requestedAt: new Date().toISOString() } }); },
      getFreshSessionHandoff: async cause => {
        const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, r.runId));
        const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, r.runId));
        expect(current.usageJson).toMatchObject({ budgetDispatch: { handedOffAt: stamp } });
        expect(events.some(event => event.eventType === "native.process_start_requested")).toBe(true);
        expect(current.runnerProfileJson?.sessionCheckpoint).toMatchObject({ identity, providerSessionId: `fix5-new-provider-${r.runId}` });
        const parts = await loader.loadParts!(48_000, r.reader, cause);
        console.log("FIX5_RESULTING_ROW", JSON.stringify({ chat, current, events, parts }));
        return parts;
      }, requireSessionCloseBeforeReturn: true,
    })).rejects.toThrow("recorded-fix5-first-input");
    expect(replacementOpened).toBe(true);
    expect(firstInput!.task.prompt).toContain(question);
    expect(firstInput!.task.prompt).toContain("Finish draft");
    expect(firstInput!.task.prompt).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
    expect(await carriedBody(r, firstInput!.task.prompt)).toContain("A8_UNRESOLVED_SOURCE_MARKER");
    console.log("FIX5_FIRST_INPUT", JSON.stringify({ chat, runId: r.runId, firstInput, body: await carriedBody(r, firstInput!.task.prompt) }));
  });

  // fix3: execute stock dispatch retention, not a hand-manufactured standard receipt.
  it.each([false, true])("fix3 R1 carries the real standard retention road, chat=%s", async chat => {
    const r = await row(chat);
    await db.update(heartbeatRuns).set({ status: "running", contextSnapshot: { issueId: r.issueId,
      ...(chat ? { conversationSessionGeneration: 2 } : {}) } }).where(eq(heartbeatRuns.id, r.oldRunId));
    const retained = await resolveAndRetainRunTrustPreset(db, { companyId, agentId, runId: r.oldRunId });
    expect(retained.trustPreset.kind).toBe("standard");
    expect(retained.executionPolicy).toBeUndefined();
    await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, r.oldRunId));
    const deliver = () => createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "person_retry", storage: r.storage } })(undefined,
      async () => ({ bytes: session(), source: "same_sandbox" }));
    expect(await deliver()).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: r.issueId, executionPolicy: {},
      ...(chat ? { conversationSessionGeneration: 2 } : {}) } }).where(eq(heartbeatRuns.id, r.oldRunId));
    expect(await deliver()).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
  });

  it.each(["false", "rejection"])("fix3 R2 names %s of the optional receipt and retains stock history", async failure => {
    const r = await row(), question = `AUTHORIZED_STOCK_QUESTION_${r.runId}`;
    const [run] = await db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, r.runId));
    // Match production's persisted run boundary; stock history precedes it, independent of DB/app clock precision.
    await db.insert(issueComments).values({ companyId, issueId: r.issueId, authorUserId: "person", body: question,
      createdAt: new Date(run.createdAt.getTime() - 1_000) });
    const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: run.createdAt,
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "person_retry", storage: r.storage } });
    loader.isAuthorized = async () => { if (failure === "rejection") throw new Error("RAW_RECEIPT_ERROR_MUST_NOT_ENTER"); return false; };
    const packet = await loader(undefined, async () => ({ bytes: session(), source: "same_sandbox" }));
    expect(packet).toContain(question);
    expect(packet).toContain("previous_session_history_authority_lost");
    expect(packet).not.toContain("previous_provider_session");
    expect(packet).not.toContain("RAW_RECEIPT_ERROR_MUST_NOT_ENTER");
  });

  it("fix3 closes over a contributor reached only through a newly discovered identity", async () => {
    const r = await row(), bridge = `bridge-${r.runId}`, first = randomUUID(), last = randomUUID();
    const provider = `file-${r.runId}`;
    await db.insert(heartbeatRuns).values([
      { id: first, companyId, agentId, nativeIssueId: r.issueId, nativeSessionId: randomUUID(), sessionIdBefore: provider, sessionIdAfter: bridge,
        contextSnapshot: { executionPolicy: { trustPreset: "standard" } } },
      { id: last, companyId, agentId, nativeIssueId: r.issueId, nativeSessionId: null,
        runnerProfileJson: { checkpointHistory: [{ identity: [{ providerBackendSessionId: bridge }] }] },
        contextSnapshot: { executionPolicy: { trustPreset: "standard" } } },
    ]);
    const reader = async () => ({ bytes: session("CLOSURE_ONLY_CONTRIBUTOR", 1, provider), source: "same_sandbox" as const });
    const deliver = () => createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "person_retry", storage: r.storage } })(undefined, reader);
    expect(await deliver()).toContain('"kind":"task_attachment"');
    await db.update(heartbeatRuns).set({ contextSnapshot: { executionPolicy: { trustPreset: "low_trust_review",
      authorizationPolicy: { trustPreset: "low_trust_review", trustBoundary: { mode: "low_trust_review", companyId, issueIds: [r.issueId] } } } } }).where(eq(heartbeatRuns.id, last));
    expect(await deliver()).toContain("previous_session_historical_output_quarantined");
    await db.update(heartbeatRuns).set({ contextSnapshot: { executionPolicy: { trustPreset: "standard" } }, nativeIssueId: null, issueId: null }).where(eq(heartbeatRuns.id, last));
    expect(await deliver()).toContain("previous_session_provenance_unavailable");
  });

  it.each(["false", "rejection"])("fix3 H-A preserves independently authorized saved questions on final receipt %s", async failure => {
    const r = await row(), question = "UNANSWERED_SAVED_PERSON_MESSAGE: please verify the missing invoice before proceeding";
    await db.insert(issueComments).values({ companyId, issueId: r.issueId, authorUserId: "person", body: question, createdAt: new Date(30_000) });
    const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "fresh", storage: r.storage } });
    let late = false;
    const validate = loader.isAuthorized!;
    loader.isAuthorized = async () => {
      if (late && failure === "rejection") throw new Error("RAW_FINAL_RECEIPT_ERROR_MUST_NOT_ENTER");
      return validate();
    };
    const reader = async () => ({ bytes: session(), source: "same_sandbox" as const });
    expect(await loader(undefined, reader)).toContain(question);
    const first = await recordFreshFirstInput(r, loader, reader, { getFirstTurnQueuedInput: async () => {
      await db.update(issues).set({ responsibleUserId: "new-task-responsible-person" }).where(eq(issues.id, r.issueId));
      late = true;
      return "CURRENT_QUEUED_REQUEST";
    } });
    expect(await createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date() })()).toContain(question);
    expect(first.task.prompt).not.toContain("previous_provider_session");
    expect(first.task.prompt).toContain(question);
    expect(first.task.prompt).toContain("Finish draft");
    expect(first.task.prompt).toContain("CURRENT_QUEUED_REQUEST");
    expect(first.task.prompt).toContain("previous_session_history_authority_lost");
    expect(first.task.prompt).not.toContain("RAW_FINAL_RECEIPT_ERROR_MUST_NOT_ENTER");
  });

  it.each([false, true].flatMap(chat => ["agent", "task", "person", "unknown_task"].map(authority => ({ chat, authority }))))(
    "fix3 H-B refuses foreign or unknown $authority authority, chat=$chat", async ({ chat, authority }) => {
      const r = await row(chat), otherAgent = randomUUID(), otherRun = randomUUID(), otherSession = randomUUID(), providerId = `file-${r.runId}`;
      const marker = "OTHER_AGENT_PRIVATE_TEXT_MUST_NOT_ENTER";
      await db.insert(agents).values({ id: otherAgent, companyId, name: "Other writer", role: "general", adapterType: "paperclip_runner" });
      await db.insert(heartbeatRuns).values({ id: otherRun, companyId, agentId: authority === "agent" ? otherAgent : agentId,
        ...(authority === "unknown_task" ? {} : { nativeIssueId: authority === "task" ? randomUUID() : r.issueId }),
        nativeSessionId: otherSession, responsibleUserId: authority === "person" ? "another-private-person" : r.descriptor.responsibleUserId, status: "succeeded",
        contextSnapshot: { executionPolicy: { trustPreset: "standard" }, ...(chat ? { conversationSessionGeneration: 2 } : {}) },
        runnerProfileJson: { sessionCheckpoint: { providerSessionId: providerId } } });
      const bytes = session(marker, 1, providerId);
      const carried = await createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
        previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "person_retry", storage: r.storage } })(undefined,
        async () => ({ bytes, source: "same_sandbox" }));
      const attachments = await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId));
      let deliveredBody = carried ?? "";
      if (attachments[0]) {
        const [asset] = await db.select().from(assets).where(eq(assets.id, attachments[0].assetId));
        const object = await r.storage.getObject(companyId, asset.objectKey), chunks: Buffer[] = [];
        for await (const chunk of object.stream) chunks.push(Buffer.from(chunk));
        deliveredBody = Buffer.concat(chunks).toString();
      }
      expect(carried).toContain("previous_session_provenance_unavailable");
      expect(attachments).toHaveLength(0);
      expect(deliveredBody).not.toContain(marker);
    });

  // catch: https://github.com/Smarty-Pants-Inc/paperclip/commit/ac0a4525e7a94bd19782567201a0db03117d4094 (HANDOVER-VERDICT H1)
  it.each([false, true].flatMap(chat => ["source_quarantined", "older_quarantined", "invalid_policy", "unattributed_parts"].map(shape => ({ chat, shape }))))(
    "H1 withholds $shape from the chat=$chat carrier after current policy becomes standard", async ({ chat, shape }) => {
      const r = await row(chat);
      const lowTrust = { trustPreset: "low_trust_review", authorizationPolicy: { trustPreset: "low_trust_review",
        trustBoundary: { mode: "low_trust_review", companyId, issueIds: [r.issueId] } } };
      if (shape === "source_quarantined" || shape === "invalid_policy") {
        await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: r.issueId,
          ...(chat ? { conversationSessionGeneration: 2 } : {}),
          executionPolicy: shape === "source_quarantined" ? lowTrust : [] } }).where(eq(heartbeatRuns.id, r.oldRunId));
      } else {
        await db.insert(heartbeatRuns).values({ id: randomUUID(), companyId, agentId, nativeIssueId: r.issueId,
          nativeSessionId: r.sessionId, status: "succeeded", createdAt: new Date("2026-11-28T21:00:00Z"),
          contextSnapshot: { issueId: r.issueId, executionPolicy: shape === "older_quarantined" ? lowTrust : { trustPreset: "standard" } } });
      }
      // The stock low-trust -> standard counterexample: only the old immutable
      // run snapshot carries quarantine; current settings must not promote it.
      await db.update(agents).set({ permissions: {} }).where(eq(agents.id, agentId));
      await db.update(issues).set({ executionPolicy: { trustPreset: "standard" } }).where(eq(issues.id, r.issueId));
      const source = session("QUARANTINED RUN REPLY AND TOOL OUTPUT"), before = hash(source);
      const text = await createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
        previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "fresh", storage: r.storage } })(undefined,
        async () => ({ bytes: source, source: "same_sandbox" }));
      expect(text).not.toContain("QUARANTINED RUN REPLY AND TOOL OUTPUT");
      expect(text).not.toContain("Finish the unposted report");
      expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
      expect(text).toContain(shape.includes("quarantined") ? "previous_session_historical_output_quarantined" : "previous_session_provenance_unavailable");
      const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, r.issueId));
      expect(comments.some(comment => comment.body.includes("Previous conversation unavailable:"))).toBe(true);
      expect(hash(source)).toBe(before);
    });

  // catch: https://github.com/Smarty-Pants-Inc/paperclip/commit/7b41239cb98dd480ddc82f822c0565633354acf5 (fix2 LIMIT)
  it.each([false, true].flatMap(chat => ["standard", "quarantined", "invalid_policy", "incomplete_receipts"].map(shape => ({ chat, shape }))))(
    "fix2 carries five attributable standard runs, then checks $shape for chat=$chat", async ({ chat, shape }) => {
      const r = await row(chat), scopeDigest = hash(`file-scope-${r.runId}`), runIds = [r.oldRunId], providerId = `file-${r.sessionId}`;
      const entries = session("RUN_0_UNRESOLVED", 1, providerId).toString().trim().split("\n").map(line => JSON.parse(line));
      let parentId = "last";
      for (let i = 1; i < 5; i++) {
        entries.push({ type: "message", id: `run-${i}-user`, parentId, timestamp: stamp, message: { role: "user", content: `Request ${i}` } });
        entries.push({ type: "message", id: `run-${i}-reply`, parentId: `run-${i}-user`, timestamp: stamp,
          message: { role: "assistant", content: `RUN_${i}_UNRESOLVED` } });
        parentId = `run-${i}-reply`;
      }
      r.path = await fixture(Buffer.from(entries.map(entry => JSON.stringify(entry)).join("\n") + "\n"));
      const profile = (id: string) => ({ nativeExecutionInput: { ...r.execution, binding: { ...r.execution.binding, runId: id } },
        sessionCheckpoint: { providerSessionId: providerId, identity: { companyId, issueId: r.issueId, agentId, runId: id, sessionId: r.sessionId }, lineage: [] } });
      await db.update(heartbeatRuns).set({ runnerProfileJson: profile(r.oldRunId) }).where(eq(heartbeatRuns.id, r.oldRunId));
      for (let i = 0; i < 4; i++) {
        const id = randomUUID(); runIds.push(id);
        await db.insert(heartbeatRuns).values({ id, companyId, agentId, nativeIssueId: r.issueId, nativeSessionId: r.sessionId,
          status: "succeeded", responsibleUserId: r.descriptor.responsibleUserId, runnerProfileJson: profile(id),
          contextSnapshot: { executionPolicy: { trustPreset: "standard" }, ...(chat ? { conversationSessionGeneration: 2 } : {}) } });
      }
      const bytes = await r.api.readPreviousPiSessionFile(r.path), before = hash(bytes);
      const reader = async () => ({ bytes, source: "same_sandbox" as const, provenance: { scopeDigest } });
      const deliver = () => createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
        previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "person_retry", storage: r.storage } })(undefined, reader);
      // This positive cell is intentionally executed in every safety case too:
      // blanket refusal is not an implementation of quarantine/completeness.
      const carried = await deliver();
      expect.soft(carried).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
      expect.soft(carried).not.toContain('"availability":"unavailable"');
      expect.soft(carried).toContain('"turns":5');
      if (chat) for (let i = 0; i < 5; i++) expect.soft(carried).toContain(`RUN_${i}_UNRESOLVED`);
      else {
        const attachments = await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId));
        expect.soft(attachments).toHaveLength(1);
        if (attachments[0]) {
          const [asset] = await db.select().from(assets).where(eq(assets.id, attachments[0].assetId));
          const object = await r.storage.getObject(companyId, asset.objectKey), chunks: Buffer[] = [];
          for await (const chunk of object.stream) chunks.push(Buffer.from(chunk));
          for (let i = 0; i < 5; i++) expect.soft(Buffer.concat(chunks).toString()).toContain(`RUN_${i}_UNRESOLVED`);
        }
      }
      if (shape !== "standard") {
        let unenumerated: string | undefined;
        if (shape === "incomplete_receipts") {
          // The file's durable custody names a real writer outside heartbeat's
          // normalized-id enumeration. Its immutable policy is missing.
          unenumerated = randomUUID();
          await db.insert(heartbeatRuns).values({ id: unenumerated, companyId, agentId, nativeIssueId: r.issueId,
            responsibleUserId: r.descriptor.responsibleUserId, nativeSessionId: null,
            contextSnapshot: { executionPolicy: [], ...(chat ? { conversationSessionGeneration: 2 } : {}) } });
          await db.insert(nativeHarnessBackups).values({ companyId, issueId: r.issueId, runId: unenumerated, scopeDigest,
            manifestSha256: `sha256:${"b".repeat(64)}`, status: "superseded", reference: {} });
        } else await db.update(heartbeatRuns).set({ contextSnapshot: shape === "invalid_policy" ? { executionPolicy: [], ...(chat ? { conversationSessionGeneration: 2 } : {}) }
          : { executionPolicy: { trustPreset: "low_trust_review", authorizationPolicy: { trustPreset: "low_trust_review",
            trustBoundary: { mode: "low_trust_review", companyId, issueIds: [r.issueId] } } } } }).where(eq(heartbeatRuns.id, runIds[2]!));
        const refused = await deliver();
        expect(refused).toContain(shape === "quarantined" ? "previous_session_historical_output_quarantined" : "previous_session_provenance_unavailable");
        expect(refused).not.toContain('"kind":"inline"');
        expect(refused).not.toContain('"kind":"task_attachment"');
        expect(refused).not.toContain("Finish the unposted report");
        if (unenumerated) {
          // Do not hide a dangling run receipt with an inner join. Even all
          // remaining run rows being standard does not prove completeness.
          await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, unenumerated));
          expect(await deliver()).toContain("previous_session_provenance_unavailable");
          await db.insert(heartbeatRuns).values({ id: unenumerated, companyId, agentId, nativeIssueId: r.issueId,
            responsibleUserId: r.descriptor.responsibleUserId, nativeSessionId: null,
            contextSnapshot: { executionPolicy: { trustPreset: "standard" }, ...(chat ? { conversationSessionGeneration: 2 } : {}) } });
          expect(await deliver()).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
        }
      }
      expect(hash(await readFile(r.path))).toBe(before);
      if (chat) expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
    });

  // catch: fix2 STEER 1: legacy writer with NULL/different normalized identity.
  it.each([false, true])("fix2 attributes a legacy file writer outside nativeSessionId enumeration, chat=%s", async chat => {
    const r = await row(chat), legacyId = randomUUID(), providerId = `file-${r.sessionId}`;
    r.path = await fixture(session("tool result", 1, providerId));
    const before = hash(await readFile(r.path));
    await db.insert(heartbeatRuns).values({ id: legacyId, companyId, agentId, nativeIssueId: r.issueId,
      responsibleUserId: r.descriptor.responsibleUserId, nativeSessionId: null,
      // Its current provider was replaced: only identity history links the old
      // file. Neither a normalized-id query nor current checkpoint finds it.
      sessionIdBefore: `replacement-${r.sessionId}`, sessionIdAfter: `replacement-${r.sessionId}`,
      runnerProfileJson: { sessionCheckpoint: { providerSessionId: `replacement-${r.sessionId}`, lineage: [{ providerSessionId: providerId }] } },
      contextSnapshot: { executionPolicy: [], ...(chat ? { conversationSessionGeneration: 2 } : {}) } });
    const reader = async () => ({ bytes: await r.api.readPreviousPiSessionFile(r.path), source: "same_sandbox" as const,
      provenance: { scopeDigest: hash(`legacy-file-${r.runId}`), filePaths: [r.path] } });
    const deliver = () => createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "person_retry", storage: r.storage } })(undefined, reader);
    const refused = await deliver();
    expect.soft(refused).toContain("previous_session_provenance_unavailable");
    expect.soft(refused).not.toContain('"kind":"inline"');
    expect.soft(refused).not.toContain('"kind":"task_attachment"');
    expect.soft(refused).not.toContain("Finish the unposted report");
    await db.update(heartbeatRuns).set({ contextSnapshot: { executionPolicy: { trustPreset: "standard" },
      ...(chat ? { conversationSessionGeneration: 2 } : {}) } }).where(eq(heartbeatRuns.id, legacyId));
    const attributed = await deliver();
    expect(attributed).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
    if (chat) expect(attributed).toContain("Finish the unposted report");
    // Legacy Pi can save the session FILE PATH, not its header UUID. The
    // read-only reader's path receipt must cover that writer as well.
    await db.update(heartbeatRuns).set({ nativeSessionId: randomUUID(), sessionIdBefore: r.path, sessionIdAfter: r.path,
      runnerProfileJson: {}, contextSnapshot: { executionPolicy: [], ...(chat ? { conversationSessionGeneration: 2 } : {}) } }).where(eq(heartbeatRuns.id, legacyId));
    expect(await deliver()).toContain("previous_session_provenance_unavailable");
    await db.update(heartbeatRuns).set({ contextSnapshot: { executionPolicy: { trustPreset: "standard" },
      ...(chat ? { conversationSessionGeneration: 2 } : {}) } }).where(eq(heartbeatRuns.id, legacyId));
    expect(await deliver()).toContain(chat ? '"kind":"inline"' : '"kind":"task_attachment"');
    expect(hash(await readFile(r.path))).toBe(before);
  });

  // catch: https://github.com/Smarty-Pants-Inc/paperclip/commit/ac0a4525e7a94bd19782567201a0db03117d4094 (HANDOVER-VERDICT H2)
  it.each(["task_history", "attachments", "queued_input"].flatMap(boundary => ["generation", "person", "assignment"].map(change => ({ boundary, change }))))(
    "H2 removes private bytes when $change changes during the $boundary await, but sends current input", async ({ boundary, change }) => {
      const r = await row(true);
      let changed = false;
      const changeAuthority = async () => {
        await db.update(issues).set(change === "generation" ? { conversationSessionGeneration: 3 }
          : change === "person" ? { responsibleUserId: `other-${r.runId}`, conversationUserId: `other-${r.runId}` }
          : { assigneeAgentId: null, conversationAgentId: null, conversationUserId: null, conversationState: null }).where(eq(issues.id, r.issueId));
        changed = true;
      };
      // Interpose ONLY after an actual PostgreSQL history SELECT completes.
      // No query result is fabricated; the helper's earlier checks still see
      // the old authority. This is the composite loader's later awaited read.
      const afterHistoryRead = (query: object): object => new Proxy(query, {
        get(target, key) {
          if (key === "then") return (resolve: (rows: unknown) => unknown, reject: (error: unknown) => unknown) =>
            Promise.resolve(target).then(async rows => { await changeAuthority(); return rows; }).then(resolve, reject);
          const value = Reflect.get(target, key);
          return typeof value === "function" ? (...args: unknown[]) => afterHistoryRead(value.apply(target, args)) : value;
        },
      });
      const historyDb = new Proxy(db, { get(target, key) {
        if (key !== "select") return Reflect.get(target, key);
        return (...args: Parameters<typeof db.select>) => {
          const query = target.select(...args);
          return boundary === "task_history" && args[0] && "boundaryId" in args[0] ? afterHistoryRead(query) : query;
        };
      } });
      const loader = createNativeSessionHandoffLoader({ db: historyDb, companyId, issueId: r.issueId, agentId, before: new Date(),
        previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "fresh", storage: r.storage } });
      const first = await recordFreshFirstInput(r, loader, async () => ({ bytes: await r.api.readPreviousPiSessionFile(r.path), source: "same_sandbox" }), {
        prepareWakeAttachmentPrompt: async () => { if (boundary === "attachments") await changeAuthority(); return "CURRENT_ATTACHMENT"; },
        getFirstTurnQueuedInput: async () => { if (boundary === "queued_input") await changeAuthority(); return "CURRENT_QUEUED_REQUEST"; },
      });
      expect(changed).toBe(true);
      expect(first.task.prompt).not.toContain("unposted report");
      expect(first.task.prompt).not.toContain("Inline previous-conversation transcript");
      expect(first.task.prompt).toContain("Finish draft");
      expect(first.task.prompt).toContain("CURRENT_ATTACHMENT");
      expect(first.task.prompt).toContain("CURRENT_QUEUED_REQUEST");
      expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
    });

  // catch: https://github.com/Smarty-Pants-Inc/paperclip/commit/ac0a4525e7a94bd19782567201a0db03117d4094 (HANDOVER-VERDICT H3)
  it.each(["unavailable", "escaped_transcript"])("H3 keeps the optional %s carrier inside remaining room without breaking sendable history", async shape => {
    const r = await row(true);
    await db.insert(issueComments).values({ companyId, issueId: r.issueId, authorUserId: "person", body: 'saved "request"\\path\nnext' });
    const before = new Date();
    const minimalNote = renderNativeSessionHandoff({ issueId: r.issueId, generation: 2, entries: [], omittedEntriesAtLeast: 0, maxBytes: 256 });
    const threshold = commandTextBytes(minimalNote);
    const reader: PreviousSessionReader = async () => shape === "unavailable" ? null
      : { bytes: session('quoted "value"\\path\n\t' + "🦊".repeat(5000)), source: "same_sandbox" };
    for (const maxBytes of [0, threshold - 1, threshold, 256, 1000, 1024]) {
      const packet = await r.api.buildPreviousProviderSessionHandoff({ db, handoff: {
        descriptor: r.descriptor, runId: r.runId, reason: "server_fresh_continuation", storage: r.storage }, maxBytes, reader });
      expect.soft(packet === null || commandTextBytes(packet) <= maxBytes, `optional packet at ${maxBytes} B`).toBe(true);
      const baseline = await Promise.allSettled([buildNativeSessionHandoff({ db, companyId, issueId: r.issueId, agentId, before, maxBytes })]);
      const composed = await Promise.allSettled([createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before,
        previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "server_fresh_continuation", storage: r.storage } })(maxBytes, reader)]);
      console.info("HANDOVER_BUDGET_PROBE", JSON.stringify({ shape, maxBytes,
        optionalBytes: packet === null ? null : commandTextBytes(packet), baseline: baseline[0]!.status,
        composed: composed[0]!.status, composedBytes: composed[0]!.status === "fulfilled" ? commandTextBytes(composed[0]!.value ?? "") : null }));
      expect.soft(composed[0]!.status, `baseline parity at ${maxBytes} B`).toBe(baseline[0]!.status);
      if (composed[0]!.status === "fulfilled") expect.soft(commandTextBytes(composed[0]!.value ?? ""), `composed packet at ${maxBytes} B`).toBeLessThanOrEqual(maxBytes);
    }
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
  });

  // catch: HANDOVERREAD finding 1, exact PostgreSQL blocked-history sequence.
  it("H2 rechecks generation 2 -> 3 after a real table lock blocks task-history loading", async () => {
    const r = await row(true);
    let release!: () => void, ready!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const locked = new Promise<void>(resolve => { ready = resolve; });
    const lock = db.transaction(async tx => {
      await tx.execute(sql`lock table issue_documents in access exclusive mode`);
      ready();
      await released;
    });
    await locked;
    const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "fresh", storage: r.storage } });
    const loading = loader(undefined, async () => ({ bytes: session(), source: "same_sandbox" })).then(text => ({ text }), error => ({ error }));
    try {
      let observedHistoryWait = false;
      for (let i = 0; i < 200 && !observedHistoryWait; i++) {
        const waiters = await db.execute(sql`select pid from pg_stat_activity where datname = current_database()
          and pid <> pg_backend_pid() and wait_event_type = 'Lock' and query like '%issue_documents%'`);
        observedHistoryWait = waiters.length > 0;
        if (!observedHistoryWait) await new Promise(resolve => setTimeout(resolve, 10));
      }
      expect(observedHistoryWait).toBe(true);
      await db.update(issues).set({ conversationSessionGeneration: 3 }).where(eq(issues.id, r.issueId));
      release(); await lock;
      const result = await loading;
      if ("error" in result) throw result.error;
      expect(result.text ?? "").not.toContain("unposted report");
      const [issue] = await db.select().from(issues).where(eq(issues.id, r.issueId));
      expect(issue.conversationSessionGeneration).toBe(3);
    } finally { release(); await lock; await loading; }
  }, 30_000);

  // catch: HANDOVERREAD finding 2 / STEER N1. Real connected-chat admission rows,
  // with NO Agent Chat conversationSessionGeneration in either wake snapshot.
  it.each(["proven", "missing_lineage", "generation_during_attachments", "principal_during_queued"])(
    "N1 captures connected-chat predecessor with %s lineage, inline or named unavailable", async shape => {
      // Admission lineage must exist BEFORE first capture. Re-entry no longer
      // replaces an already captured task descriptor with a new chat scope.
      const r = await row(false, false);
      const applicationId = randomUUID(), connectionId = randomUUID(), endpointId = randomUUID(), conversationId = randomUUID(), principalId = randomUUID();
      await db.insert(toolApplications).values({ id: applicationId, companyId, name: `channel-${r.runId}`, type: "chat" });
      await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Channel", uid: r.runId, transport: "chat_sdk", connectionPurpose: "channel" });
      await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "slack", publicId: r.runId, assignedAgentId: agentId, status: "active" });
      await db.insert(chatExternalPrincipals).values({ id: principalId, companyId, provider: "slack", providerAccountId: r.runId, externalId: "person" });
      await db.insert(chatConversations).values({ id: conversationId, companyId, endpointId, issueId: r.issueId,
        externalConversationId: r.runId, externalThreadId: "thread", externalLabel: "Private conversation", sessionGeneration: 7, isDirectMessage: true });
      await db.update(issues).set({ originKind: "chat_channel", originId: conversationId }).where(eq(issues.id, r.issueId));
      const comments = await db.insert(issueComments).values(["old", "current"].map(body => ({ companyId, issueId: r.issueId, authorUserId: "person", body }))).returning();
      for (const [index, runId] of [r.oldRunId, r.runId].entries()) {
        await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: r.issueId, chatConversationId: conversationId,
          wakeCommentId: comments[index]!.id, executionPolicy: { trustPreset: "standard" } } }).where(eq(heartbeatRuns.id, runId));
        if (shape !== "missing_lineage") await db.insert(chatActions).values({ companyId, endpointId, conversationId, principalId,
          kind: "inbound_wakeup", providerActionId: `wake-${runId}`, status: "processed", payload: {
            version: 1, issueId: r.issueId, agentId, commentId: comments[index]!.id, sessionGeneration: 7,
          } });
      }
      const descriptor = await r.api.capturePreviousProviderSession({ db, companyId, issueId: r.issueId, agentId, currentRunId: r.runId, before: new Date(), preferredRunId: r.oldRunId });
      expect(descriptor).not.toBeNull();
      const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
        previousProviderSession: { descriptor: descriptor!, runId: r.runId, reason: "provider_started_fresh_without_recovery", storage: r.storage } });
      const first = await recordFreshFirstInput(r, loader, async () => ({ bytes: session(), source: "same_sandbox" }), {
        prepareWakeAttachmentPrompt: async () => {
          if (shape === "generation_during_attachments") await db.update(chatConversations).set({ sessionGeneration: 8 }).where(eq(chatConversations.id, conversationId));
          return "CURRENT_CONNECTED_ATTACHMENT";
        },
        getFirstTurnQueuedInput: async () => {
          if (shape === "principal_during_queued") await db.update(chatActions).set({ principalId: null }).where(eq(chatActions.conversationId, conversationId));
          return "CURRENT_CONNECTED_REQUEST";
        },
      });
      if (shape === "proven") expect(first.task.prompt).toContain("Inline previous-conversation transcript");
      else expect(first.task.prompt).not.toContain("unposted report");
      if (shape === "missing_lineage") {
        expect(first.task.prompt).toContain("previous_session_connected_chat_lineage_unavailable");
        const notices = await db.select().from(issueComments).where(eq(issueComments.issueId, r.issueId));
        expect(notices.some(row => row.body.includes("previous_session_connected_chat_lineage_unavailable"))).toBe(true);
      }
      expect(first.task.prompt).toContain("CURRENT_CONNECTED_REQUEST");
      expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, r.issueId))).toHaveLength(0);
    });

  // catch: HANDOVERREAD finding 4 / STEER N2: actual rebind refusal, no error payload.
  it.each(["checkpoint_missing", "previous_execution_input_incompatible", "tool_contract_changed", "execution_contract_changed"] as const)(
    "N2 carries the actual %s rebind cause into the header and one NOTICE", async cause => {
      const r = await row(true);
      const profile = { nativeExecutionInput: cause === "previous_execution_input_incompatible" ? { ...r.execution, unexpected: "RAW_PARSE_PAYLOAD" } : r.execution,
        nativeToolContractFingerprint: cause === "tool_contract_changed" ? "retired" : nativeToolContractFingerprintForTarget("local", "pi_rpc"),
        ...(cause === "checkpoint_missing" ? {} : { sessionCheckpoint: { sessionId: "driver-old", identity: {
          companyId, issueId: r.issueId, agentId, runId: r.oldRunId, sessionId: r.sessionId,
        } } }),
      };
      await db.update(heartbeatRuns).set({ runnerProfileJson: profile }).where(eq(heartbeatRuns.id, r.oldRunId));
      const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, r.oldRunId));
      const result = buildNativeExecutionWithCheckpoint({ previousRun: source, normalizedSessionId: r.sessionId,
        buildExecution: ({ normalizedSessionId }) => ({ ...r.execution, binding: { ...r.execution.binding, runId: r.runId },
          task: { ...r.execution.task, ...(cause === "execution_contract_changed" ? { workMode: "planning" as const } : {}) },
          session: { ...r.execution.session, normalizedSessionId } }),
      });
      expect(result.checkpoint).toBeNull();
      expect((result as typeof result & { freshSessionReason?: string }).freshSessionReason).toBe(cause);
      const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
        previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "provider_started_fresh_without_recovery", storage: r.storage } });
      loader.replacementReason = result.freshSessionReason ?? undefined;
      const text = await loader(undefined, async () => ({ bytes: session(), source: "same_sandbox" }));
      expect(text?.split("\n")[0]).toContain(cause);
      expect(text).toContain(`NOTICE: ${cause}.`);
      expect(text).not.toContain("RAW_PARSE_PAYLOAD");
      const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, r.issueId));
      expect(comments.filter(row => row.body.startsWith(`NOTICE: ${cause}.`))).toHaveLength(1);
    });

  it("N2 carries a provider's actual lost-state replacement cause through the runtime to the first input and NOTICE", async () => {
    const r = await row(true);
    const loader = createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "provider_started_fresh_without_recovery", storage: r.storage } });
    const first = await recordFreshFirstInput(r, loader, async () => ({ bytes: session(), source: "same_sandbox" }), {}, true);
    expect(first.task.prompt.split("\n")[0]).toContain("provider_state_unavailable");
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, r.issueId));
    expect(comments.filter(row => row.body.startsWith("NOTICE: provider_state_unavailable."))).toHaveLength(1);
    expect(JSON.stringify({ first, comments })).not.toContain("RAW_PROVIDER_PAYLOAD_MUST_NOT_REACH_NOTICE");
  });

  // catch: HANDOVERREAD finding 5 / STEER N3: no impossible read/unknown-step order.
  it.each(["missing_source", "secret_refusal"])("N3 uses a truthful unavailable instruction for %s", async shape => {
    const r = await row(true);
    const text = await createNativeSessionHandoffLoader({ db, companyId, issueId: r.issueId, agentId, before: new Date(),
      previousProviderSession: { descriptor: r.descriptor, runId: r.runId, reason: "provider_started_fresh_without_recovery", storage: r.storage } })(undefined,
      async () => shape === "missing_source" ? null : { bytes: session("sk-proj-" + "z".repeat(48)), source: "same_sandbox" });
    expect(text?.split("\n")[0]).toContain("The previous session could not be read");
    expect(text?.split("\n")[0]).toContain("Continue from the task's own authorized history and current request");
    expect(text).not.toContain("read the unavailable");
    expect(text).not.toContain("continue from its last unresolved step");
    expect(text).not.toContain("Inline previous-conversation transcript");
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
    // row() published and pinned this exact generation at first capture.
    const root = api.scopedRunnerdStateRoot(r.execution), backup = join(root, "failover-backups", "current");
    const path = join(backup, "runner", "pi-sessions", hash(r.sessionId), "session.jsonl"), bytes = session("tool result", 1, r.savedProviderId);
    // A8: a kept normalized id can now point to a replacement provider file.
    // Real files, not a transport mock: that live file must not be handed as old.
    const live = join(root, "runner", "pi-sessions", hash(r.sessionId));
    await mkdir(live, { recursive: true });
    await writeFile(join(live, "session.jsonl"), session("NEW_PROVIDER_FILE_NOT_THE_PREDECESSOR"), { mode: 0o400 });
    await mkdir(join(root, "control-plane"), { recursive: true });
    await writeFile(join(root, "control-plane", "control-plane-state.json"), JSON.stringify({ identity: {
      runnerInstanceId: r.descriptor.runnerInstanceId, normalizedSessionId: r.sessionId,
    } }));
    const currentExecution = { ...r.execution, binding: { ...r.execution.binding, runId: r.runId } };
    const found = await api.readPreviousProviderSessionSource({ db, source: r.descriptor, execution: currentExecution });
    expect(found?.source).toBe("verified_harness_save");
    expect(found?.provenance).toMatchObject({ scopeDigest: expect.stringMatching(/^[a-f0-9]{64}$/),
      manifest: { normalizedSessionId: r.sessionId, providerSessionIdentity: { providerSessionId: r.savedProviderId } } });
    expect(found?.bytes).toEqual(bytes);
    expect(found?.bytes.toString()).not.toContain("NEW_PROVIDER_FILE_NOT_THE_PREDECESSOR");
    expect(hash(await readFile(path))).toBe(hash(bytes));
    await writeFile(path, session("corrupted"));
    expect(await api.readPreviousProviderSessionSource({ db, source: r.descriptor, execution: currentExecution })).toBeNull();
    expect(await readFile(path)).toEqual(session("corrupted"));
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
