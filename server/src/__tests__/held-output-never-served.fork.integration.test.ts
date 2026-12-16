import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { LiveEvent } from "@paperclipai/shared";
import * as schema from "@paperclipai/db";
import { createLocalEncryptedCipher } from "../secrets/local-encrypted-provider.js";
import { HELD_OUTPUT_KEY } from "../redaction.js";
import { liveEventEntry, materializeLiveEvent, readLiveEventSourceRows } from "../realtime/live-event-source-rows.js";
import { readCustomerSuccessResource } from "../services/customer-success-inspection.js";
import { feedbackService } from "../services/feedback.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import type { StorageService } from "../storage/types.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A native event row stores the text its streams held back, encrypted, so a restarted control plane can settle it
// (paperclip-control-plane-port.ts). That recovery state is never delivered: not by the live events a split process
// rehydrates, the support inspection list and search, or a shared feedback bundle.
suite("a stored event's held output is never served", () => {
  let db: schema.Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let directory: string;
  const storage = {} as unknown as StorageService;

  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), "held-output-never-served-"));
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("base64"));
    vi.stubEnv("CLAUDE_CONFIG_DIR", join(directory, "claude"));
    database = await startEmbeddedPostgresTestDatabase("held-output-never-served-");
    db = schema.createDb(database.connectionString);
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await rm(directory, { recursive: true, force: true });
  });

  /** A run whose agent comment has a stored event with held output, as the control plane writes one. */
  async function seed() {
    const [company] = await db.insert(schema.companies).values({ name: "Held", issuePrefix: `H${randomUUID().slice(0, 5)}`,
      requireBoardApprovalForNewAgents: false }).returning();
    const [agent] = await db.insert(schema.agents).values({ companyId: company!.id, name: "Worker", role: "engineer", status: "active",
      adapterType: "claude_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    const [issue] = await db.insert(schema.issues).values({ companyId: company!.id, title: "Held output", status: "todo",
      priority: "medium", createdByUserId: "user-1" }).returning();
    const [run] = await db.insert(schema.heartbeatRuns).values({ companyId: company!.id, agentId: agent!.id, invocationSource: "manual",
      status: "succeeded", sessionIdAfter: randomUUID(), startedAt: new Date(), finishedAt: new Date() }).returning();
    const [comment] = await db.insert(schema.issueComments).values({ companyId: company!.id, issueId: issue!.id,
      authorAgentId: agent!.id, createdByRunId: run!.id, body: "Checked the status." }).returning();
    const held = createLocalEncryptedCipher("write").encrypt(JSON.stringify({ version: 1, streams: [{ key: "s", pending: "check_status." }] }));
    const [event] = await db.insert(schema.heartbeatRunEvents).values({ companyId: company!.id, runId: run!.id, agentId: agent!.id,
      seq: 1, eventType: "item.delta", stream: "system",
      payload: { prpEvent: { eventType: "item.delta", payload: { text: "Checked " } }, [HELD_OUTPUT_KEY]: held } }).returning();
    return { company: company!, agent: agent!, issue: issue!, run: run!, comment: comment!, event: event!, ciphertext: held.ciphertext as string };
  }
  const leaks = (value: unknown, ciphertext: string) => {
    const text = JSON.stringify(value);
    return text.includes(HELD_OUTPUT_KEY) || text.includes(ciphertext);
  };

  it("leaves it out of a live event rehydrated from its row", async () => {
    const f = await seed();
    const live = { id: 1, companyId: f.company.id, type: "heartbeat.run.event", createdAt: new Date().toISOString(),
      payload: { runId: f.run.id, agentId: f.agent.id, seq: 1, eventType: "item.delta", stream: "system", level: "info", payload: {} } } as LiveEvent;
    const entry = liveEventEntry(live, { runEventId: Number(f.event.id) });
    const rows = await readLiveEventSourceRows(db, [entry]);
    const delivered = materializeLiveEvent(entry as Parameters<typeof materializeLiveEvent>[0], rows);
    expect(delivered?.payload.payload).toMatchObject({ prpEvent: { eventType: "item.delta" } });
    expect(leaks(delivered, f.ciphertext)).toBe(false);
  });

  it("leaves it out of the support inspection list", async () => {
    const f = await seed();
    const listed = await readCustomerSuccessResource(db, storage, { operation: "list", resource: "runEvents", companyId: f.company.id,
      parentId: f.run.id } as Parameters<typeof readCustomerSuccessResource>[2]);
    expect(JSON.stringify(listed)).toContain("Checked ");
    expect(leaks(listed, f.ciphertext)).toBe(false);
  });

  it("leaves it out of the support run search's excerpts", async () => {
    const f = await seed();
    const searched = await readCustomerSuccessResource(db, storage, { operation: "runs.search", companyId: f.company.id,
      patterns: [f.ciphertext.slice(0, 24)], createdAfter: new Date(Date.now() - 86_400_000).toISOString(), includeExcerpts: true });
    expect(leaks(searched, f.ciphertext)).toBe(false);
  });

  it("leaves it out of a shared feedback bundle", async () => {
    const f = await seed();
    const uploadTraceBundle = vi.fn().mockResolvedValue({ objectKey: "feedback-traces/test.json" });
    await instanceSettingsService(db).updateGeneral({ feedbackDataSharingPreference: "allowed" });
    const service = feedbackService(db, { shareClient: { uploadTraceBundle } });
    await service.saveIssueVote({ issueId: f.issue.id, targetType: "issue_comment", targetId: f.comment.id, vote: "up",
      authorUserId: "user-1", allowSharing: true });
    await service.flushPendingFeedbackTraces();
    expect(uploadTraceBundle).toHaveBeenCalledTimes(1);
    const bundle = uploadTraceBundle.mock.calls[0]![0] as { files?: Array<{ path: string; contents: string }> };
    expect(bundle.files?.map(file => file.path)).toContain("paperclip/run-events.json");
    expect(leaks(bundle, f.ciphertext)).toBe(false);
  });
});
