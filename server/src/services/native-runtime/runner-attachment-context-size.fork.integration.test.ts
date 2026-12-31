import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import type { Server } from "node:http";
import { connect, createServer, type AddressInfo, type Server as TcpServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents, assets, companies, completionContracts, createDb, heartbeatRuns, issueAttachments, issueComments, issues,
  issueThreadInteractions, nativeRunFinalizations, nativeRunResults, workAssessments,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { stageNativeRunnerWakeAttachments, type NativeRunnerAttachmentSource } from "./native-runner-file-handoff.js";
import { NATIVE_STATUS_ARBITER_POLICY_VERSION } from "./status-arbiter.js";
import { commitNativeStatusDecision } from "./status-decision-committer.js";
import {
  createRunnerAttachmentGrant, RUNNER_ATTACHMENT_DOWNLOAD_PATH, runnerAttachmentDownloadRoutes,
} from "./runner-attachment-download.js";

// An agent that comes back to a task gets the task's files one by one, and its right to each is checked before and after
// the read. The run's saved context, megabytes on a long task, decides that, but only a few of its fields do.
const env = { PAPERCLIP_AGENT_JWT_SECRET: randomUUID() };
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let storage: ReturnType<typeof createStorageService>;
let folder: string, server: Server, wire: TcpServer, origin: string;
/** Bytes the database has sent to the server. */
let received = 0;
/** Files opened in the storage, and what happens while one is being read. */
let opened = 0;
let whileReading: () => Promise<unknown> = async () => undefined;

beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("paperclip-attachment-context-");
  const target = new URL(database.connectionString);
  wire = createServer(client => {
    const upstream = connect(Number(target.port), target.hostname);
    upstream.on("data", chunk => { received += chunk.length; });
    client.pipe(upstream).pipe(client);
    client.on("error", () => upstream.destroy());
    upstream.on("error", () => client.destroy());
  });
  await new Promise<void>(resolve => { wire.listen(0, "127.0.0.1", resolve); });
  const counted = new URL(target);
  counted.hostname = "127.0.0.1";
  counted.port = String((wire.address() as AddressInfo).port);
  db = createDb(counted.href);
  folder = await mkdtemp(path.join(tmpdir(), "paperclip-attachment-context-"));
  const disk = createLocalDiskStorageProvider(folder);
  storage = createStorageService({ ...disk, getObject: async input => {
    opened += 1;
    const object = await disk.getObject(input);
    await whileReading();
    return object;
  } });
  const app = express().use(runnerAttachmentDownloadRoutes(db, storage, env));
  server = await new Promise<Server>(resolve => { const listening = app.listen(0, "127.0.0.1", () => resolve(listening)); });
  origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}, 90_000);
afterAll(async () => {
  await new Promise(resolve => { server ? server.close(resolve) : resolve(null); });
  await db?.$client.end();
  await new Promise(resolve => { wire ? wire.close(resolve) : resolve(null); });
  await database?.cleanup();
  if (folder) await rm(folder, { recursive: true, force: true });
});

type Context = typeof heartbeatRuns.$inferInsert.contextSnapshot;
type File = NativeRunnerAttachmentSource & { name: string };

/** A task with an agent at work on it, two comments with files, one file on the task itself and one nobody sent. */
async function scene() {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), userId = "carol";
  const binding: Record<"companyId" | "agentId" | "issueId" | "runId", string> = { companyId, agentId, issueId, runId };
  await db.insert(companies).values({ id: companyId, name: "Files", issuePrefix: `F${companyId.slice(0, 6)}` });
  const agent = (id: string, name: string) => db.insert(agents).values({ id, companyId, name, adapterType: "paperclip_runner",
    adapterConfig: {}, status: "active" });
  await agent(agentId, "Lyra");
  await db.insert(issues).values({ id: issueId, companyId, title: "Sort the files", status: "in_progress", workMode: "standard",
    assigneeAgentId: agentId });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
    nativeIssueId: issueId, invocationSource: "assignment", contextSnapshot: {} });
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));

  const files: File[] = [];
  const file = async (name: string, sourceCommentId: string | null, issueLevel = false) => {
    const body = Buffer.from(`the bytes of ${name}`);
    const stored = await storage.putFile({ companyId, namespace: `issues/${issueId}`, originalFilename: name, contentType: "text/plain", body });
    const [asset] = await db.insert(assets).values({ companyId, provider: stored.provider, objectKey: stored.objectKey,
      contentType: stored.contentType, byteSize: stored.byteSize, sha256: stored.sha256, originalFilename: name, createdByUserId: userId }).returning();
    const [attachment] = await db.insert(issueAttachments).values({ companyId, issueId, assetId: asset!.id,
      issueCommentId: sourceCommentId, issueLevel }).returning();
    const made: File = { name, kind: "wake", attachmentId: attachment!.id, sourceCommentId, contentType: "text/plain",
      byteSize: body.length, sha256: createHash("sha256").update(body).digest("hex") };
    files.push(made);
    return made;
  };
  const comment = async (...names: string[]) => {
    const [row] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, body: "Here they are" }).returning();
    for (const name of names) await file(name, row!.id);
    return { id: row!.id, body: "Here they are",
      attachments: files.filter(({ sourceCommentId }) => sourceCommentId === row!.id).map(({ attachmentId: id, name }) => ({ id, name })) };
  };
  const first = await comment("one-a", "one-b"), second = await comment("two-a");
  await file("task", null, true);
  await file("unsent", null);

  const save = (contextSnapshot: unknown) => db.update(heartbeatRuns).set({ contextSnapshot: contextSnapshot as Context }).where(eq(heartbeatRuns.id, runId));
  const download = async (source: NativeRunnerAttachmentSource, to = binding) => {
    const { kind, attachmentId, sourceCommentId, contentType, byteSize, sha256 } = source;
    const { token } = createRunnerAttachmentGrant(to, { kind, attachmentId, sourceCommentId, contentType, byteSize, sha256 },
      "turn", "https://tenant.example/file", env);
    const response = await fetch(origin + RUNNER_ATTACHMENT_DOWNLOAD_PATH, { headers: { Authorization: `Bearer ${token}` } });
    return { status: response.status, body: await response.text() };
  };
  /** What a start gives the agent, in order, and what the route serves of all the task's files when each is asked for. */
  const given = async (to = binding) => {
    const name = (id: string) => files.find(({ attachmentId }) => attachmentId === id)?.name ?? "unknown";
    const start = await stageNativeRunnerWakeAttachments({ db, storage, binding: { ...to, workspaceRoot: folder, executionTargetKind: "remote" },
      downloadRemoteAttachment: async source => {
        const { status, body } = await download(source, to);
        if (status !== 200) throw new Error(`refused with ${status}`);
        return `/run/${body}`;
      } }).then(({ attachments }) => attachments.map(({ id, runnerLocalPath, unavailableReason, taskAttachment }) =>
        runnerLocalPath === `/run/the bytes of ${name(id)}` ? `${name(id)}${taskAttachment ? " (on the task)" : ""}` : `${name(id)}: ${unavailableReason}`),
      (error: Error) => error.message);
    const served: string[] = [];
    for (const source of files) {
      const { status, body } = await download(source, to);
      if (status === 200) served.push(source.name);
      else expect({ status, body }).toEqual({ status: 404, body: "" });
    }
    return { start, served };
  };
  return { ...binding, binding, agent, files, file, comment, first, second, save, download, given };
}

const refused = { start: "paperclip_runner_attachment_staging_not_authorized", served: [] };
const onlyTask = { start: ["task (on the task)"], served: ["task"] };

it("gives the files of the comments a run was woken by, then the task's own", async () => {
  const { save, given, first, second } = await scene();
  const rest = { issueId: "elsewhere", executionContinuation: { messages: [{ attachments: second.attachments }] } };
  await save({ ...rest, paperclipWake: { comments: [first], commentIds: [first.id], reason: "issue_commented" } });
  expect(await given()).toEqual({ start: ["one-a", "one-b", "task (on the task)"], served: ["one-a", "one-b", "task"] });
  // Several comments, in the order of the wake, and a file named twice only once.
  await save({ ...rest, paperclipWake: { comments: [second, { id: randomUUID(), body: "No file" }, first, second] } });
  expect(await given()).toEqual({ start: ["two-a", "one-a", "one-b", "task (on the task)"], served: ["one-a", "one-b", "two-a", "task"] });
  // A file under a comment it doesn't belong to.
  await save({ paperclipWake: { comments: [{ id: second.id, attachments: first.attachments.slice(0, 1) }] } });
  expect(await given()).toEqual({ start: ["one-a: attachment_binding_unavailable", "task (on the task)"], served: ["task"] });
}, 60_000);

it("gives only the task's own file without a comment, whatever else the context holds", async () => {
  const { save, given, first } = await scene();
  const comments = [first];
  for (const context of [null, {}, { paperclipWake: null }, { paperclipWake: {} }, { paperclipWake: "text" }, { paperclipWake: comments },
    { paperclipWake: { comments: null } }, { paperclipWake: { comments: { 0: first } } }, { paperclipWake: JSON.stringify({ comments }) },
    { paperclipWake: { comments: [null, "text", first.id, { id: 7, attachments: first.attachments }, { id: first.id, attachments: "none" },
      { id: first.id, attachments: [null, { id: 7 }, { id: "short" }] }] } },
    { comments }, [{ paperclipWake: { comments } }], 7, true]) {
    await save(context);
    expect({ context, ...await given() }).toEqual({ context, ...onlyTask });
  }
}, 60_000);

it("reads a context that was saved as text like any other", async () => {
  const { save, given, first, runId } = await scene();
  await save(JSON.stringify({ paperclipWake: { comments: [first] } }));
  const [{ kind }] = await db.select({ kind: sql<string>`jsonb_typeof(${heartbeatRuns.contextSnapshot})` }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  expect(kind).toBe("string");
  expect(await given()).toEqual({ start: ["one-a", "one-b", "task (on the task)"], served: ["one-a", "one-b", "task"] });
}, 60_000);

it("gives a low-trust task's agent the comment's files and not the task's own", async () => {
  const { save, given, first, issueId } = await scene();
  await db.update(issues).set({ sourceTrust: { preset: LOW_TRUST_REVIEW_PRESET, disposition: "quarantined" } as never }).where(eq(issues.id, issueId));
  await save({ paperclipWake: { comments: [first] } });
  expect(await given()).toEqual({ start: ["one-a", "one-b"], served: ["one-a", "one-b"] });
}, 60_000);

it("refuses more files than a start may give", async () => {
  const { save, given, comment } = await scene();
  const many = await comment(...Array.from({ length: 21 }, (_, index) => `many-${index}`));
  await save({ paperclipWake: { comments: [many] } });
  expect(await given()).toEqual({ start: "paperclip_runner_attachment_staging_count_denied", served: [] });
}, 60_000);

it("serves a run only while it is at work", async () => {
  const { save, given, first, runId } = await scene();
  await save({ paperclipWake: { comments: [first] } });
  const failed = (name: string) => `${name}: attachment_staging_failed`;
  await db.update(heartbeatRuns).set({ status: "queued" }).where(eq(heartbeatRuns.id, runId));
  expect(await given()).toEqual({ start: [failed("one-a"), failed("one-b"), failed("task")], served: [] });
  for (const status of ["succeeded", "failed", "cancelled"]) {
    await db.update(heartbeatRuns).set({ status }).where(eq(heartbeatRuns.id, runId));
    expect(await given()).toEqual(refused);
  }
}, 60_000);

it("gives a reviewer the files only with the review its run was started for", async () => {
  const { companyId, agentId, issueId, runId, agent, first, given } = await scene();
  const reviewer = randomUUID(), contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID(), owner = { companyId, issueId, runId };
  await agent(reviewer, "Orion");
  const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
  await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
    policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
    contractJson: { revision: "1", objective: "Sort the files", criteria: [] }, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
  await db.update(heartbeatRuns).set({ completionContractId: contractId, completionContractSha256: contractId }).where(eq(heartbeatRuns.id, runId));
  await db.insert(nativeRunResults).values({ ...owner, id: resultId, completionContractId: contractId, serverFingerprint: resultId,
    schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
  await db.insert(workAssessments).values({ ...owner, id: assessmentId, contractId, resultId, triggerKind: "native_result", triggerActorCompanyId: companyId,
    priorIssueStatus: issue!.status, priorStatusVersion: issue!.statusVersion, policyVersion: "test", assessmentJson: {}, inputDigest: assessmentId });
  await db.insert(nativeRunFinalizations).values({ ...owner, phase: "arbitrating", resultId });
  const { decision } = await commitNativeStatusDecision({ db, ...owner, assessmentId, priorStatus: issue!.status, priorStatusVersion: issue!.statusVersion,
    priorDecisionId: issue!.lastStatusDecisionId, decision: { policyVersion: NATIVE_STATUS_ARBITER_POLICY_VERSION, statusAction: "in_review",
      toStatus: "in_review", reasonCode: "review_requested", unblockDescriptor: null,
      effects: [{ kind: "bind_reviewer", ownerAgentId: reviewer, ownerUserId: null, prompt: "Check the files" }] } });
  const [interaction] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));
  const review = { nativeReviewInteractionId: interaction!.id, nativeReviewDecisionId: decision.id }, paperclipWake = { comments: [first] };
  const [reviewRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: reviewer, status: "running", runtimeMode: "native",
    nativeIssueId: issueId, invocationSource: "assignment", contextSnapshot: {} }).returning();
  await db.update(issues).set({ executionRunId: reviewRun!.id }).where(eq(issues.id, issueId));
  const asReviewer = async (context: unknown) => {
    await db.update(heartbeatRuns).set({ contextSnapshot: context as Context }).where(eq(heartbeatRuns.id, reviewRun!.id));
    return given({ companyId, issueId, agentId: reviewer, runId: reviewRun!.id });
  };
  const files = { start: ["one-a", "one-b", "task (on the task)"], served: ["one-a", "one-b", "task"] };
  expect(await asReviewer({ ...review, paperclipWake })).toEqual(files);
  expect(await asReviewer(JSON.stringify({ ...review, paperclipWake }))).toEqual(files);
  expect(await asReviewer(review)).toEqual(onlyTask);
  for (const context of [null, { paperclipWake }, { ...review, nativeReviewDecisionId: undefined, paperclipWake },
    { ...review, nativeReviewInteractionId: null, paperclipWake }, { ...review, nativeReviewDecisionId: randomUUID(), paperclipWake },
    { ...review, nativeReviewInteractionId: [interaction!.id], paperclipWake }, { paperclipWake: { ...review, ...paperclipWake } }, [review]]) {
    expect({ context, ...await asReviewer(context) }).toEqual({ context, ...refused });
  }
  // The worker's own run has lost the task to the review.
  expect(await given({ companyId, issueId, agentId, runId })).toEqual(refused);
}, 60_000);

it("checks 20 files without reading the 5 MB the run has saved", async () => {
  const { given, comment, file, runId } = await scene();
  const many = await comment(...Array.from({ length: 12 }, (_, index) => `many-${index}`));
  for (let index = 1; index < 8; index += 1) await file(`task-${index}`, null, true);
  // Text that doesn't pack away to nothing, most of it in the task's history and some of it in the wake.
  await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_build_object(
      'executionContinuation', jsonb_build_object('companyId', company_id, 'issueId', native_issue_id,
        'messages', (select jsonb_agg(md5(n::text) || md5((-n)::text)) from generate_series(1, 64000) n)),
      'paperclipWake', jsonb_build_object('comments', ${JSON.stringify([many])}::text::jsonb,
        'thread', (select jsonb_agg(md5('t' || n) || md5('u' || n)) from generate_series(1, 16000) n))) where id = ${runId}::uuid`);
  const [{ size }] = await db.select({ size: sql<number>`length(${heartbeatRuns.contextSnapshot}::text)` }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  expect(size).toBeGreaterThan(5_000_000);
  received = 0;
  const { start } = await given();
  expect(start).toEqual([...many.attachments.map(({ name }) => name), "task (on the task)", ...Array.from({ length: 7 }, (_, index) => `task-${index + 1} (on the task)`)]);
  expect(received).toBeLessThan(1_000_000);
}, 120_000);

it("sends no byte of a file when the right to it is withdrawn while it is read", async () => {
  const withdrawals: [string, "one-a" | "task", (at: Awaited<ReturnType<typeof scene>>) => PromiseLike<unknown>][] = [
    ["the run ends", "one-a", ({ runId }) => db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, runId))],
    ["the wake no longer names the file", "one-a", ({ save, second }) => save({ paperclipWake: { comments: [second] } })],
    ["the task goes to another run", "one-a", ({ issueId }) => db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId))],
    ["the task goes to somebody else", "one-a", ({ issueId }) => db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, issueId))],
    ["the agent is paused", "one-a", ({ agentId }) => db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId))],
    ["the task becomes low-trust", "task", ({ issueId }) => db.update(issues).set({ sourceTrust: { preset: LOW_TRUST_REVIEW_PRESET, disposition: "quarantined" } as never }).where(eq(issues.id, issueId))],
    ["the file is taken off the task", "task", ({ files }) => db.delete(issueAttachments).where(eq(issueAttachments.id, files.find(({ name }) => name === "task")!.attachmentId))],
  ];
  for (const [what, name, withdraw] of withdrawals) {
    const at = await scene();
    await at.save({ paperclipWake: { comments: [at.first] } });
    const source = at.files.find(file => file.name === name)!;
    expect({ what, ...await at.download(source) }).toEqual({ what, status: 200, body: `the bytes of ${name}` });
    opened = 0;
    whileReading = async () => { await withdraw(at); };
    try { expect({ what, ...await at.download(source), opened }).toEqual({ what, status: 404, body: "", opened: 1 }); }
    finally { whileReading = async () => undefined; }
    // Withdrawn before the read: the file isn't even opened.
    expect({ what, ...await at.download(source), opened }).toEqual({ what, status: 404, body: "", opened: 1 });
  }
}, 60_000);
