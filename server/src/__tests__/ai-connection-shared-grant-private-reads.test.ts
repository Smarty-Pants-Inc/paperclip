import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { createDb, agents, authUsers, companies, companyMemberships, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { managedAiTaskSessionCompatible, sharedAudienceForSave } from "../services/managed-ai-session-personal-use.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { trackedNativeSession } from "./helpers/tracked-native-session.js";
import { PaperclipRunnerSemanticAuthority } from "../services/native-runtime/runner-semantic-authority.js";

// Another person's private task must not reach the next writer through a continued conversation on the company's own AI
// account. Real Postgres, the real Runner tool authority (search_tasks, answered as the run's responsible person), the
// real session save and the real session decision; PARTIAL: no provider or Runner process runs. At a9f58b93 a
// conversation whose run found carol's private task still continues for dave.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
type Runtime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
const runtimes: Runtime[] = [];

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-shared-grant-private-reads-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "shared-grant-private-reads");
  database = await startEmbeddedPostgresTestDatabase("paperclip-shared-grant-private-reads-");
  db = createDb(database.connectionString);
}, 90_000);
afterAll(async () => {
  for (const runtime of runtimes) await runtime.cleanup();
  await database?.cleanup();
  vi.unstubAllEnvs();
  if (home) await rm(home, { recursive: true, force: true });
});

/** A company where no one holds a personal credential, its Runner agent, the company's own AI key and a shared task S. */
async function company() {
  const companyId = randomUUID(), agentId = randomUUID(), shared = randomUUID();
  const carol = `carol-${companyId.slice(0, 8)}`, dave = `dave-${companyId.slice(0, 8)}`;
  await db.insert(companies).values({ id: companyId, name: "Private reads", issuePrefix: `P${companyId.slice(0, 6)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Lyra", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex" }, status: "active" });
  await db.insert(authUsers).values([carol, dave].map(id =>
    ({ id, name: id, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() })));
  await db.insert(companyMemberships).values([carol, dave].map(principalId =>
    ({ companyId, principalId, principalType: "user", status: "active", membershipRole: "operator" })));
  await db.insert(issues).values({ id: shared, companyId, title: "Shared task S", status: "in_progress", workMode: "standard",
    assigneeAgentId: agentId });
  const connection = await aiConnectionService(db).save(companyId, carol, { provider: "anthropic", method: "api_key", ownership: "shared",
    name: "Company key", apiKey: "fixture-private-reads", agentIds: [], allAgents: true }, "fixture-private-reads");
  const runtime = async (responsibleUserId: string) => {
    const prepared = await prepareManagedAiRuntime(db, { companyId, agentId, responsibleUserId, adapterType: "claude_local",
      binding: { provider: "anthropic", method: "api_key", mode: "shared", ...connection } as never, config: {} });
    runtimes.push(prepared);
    return prepared;
  };
  /** A native run of S for `person`, S's execution run, as the Runner's tools see it. */
  const runOfS = async (person: string) => {
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", runtimeMode: "native",
      invocationSource: "on_demand", responsibleUserId: person, nativeIssueId: shared, issueId: shared,
      contextSnapshot: { issueId: shared } }).returning();
    await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, shared));
    return run!;
  };
  const tools = (runId: string) => new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId: shared, runId });
  const coordinator = (runId: string) => new PaperclipRunnerSemanticAuthority(db, { companyId, agentId, issueId: shared, runId });
  return { companyId, agentId, shared, carol, dave, runtime, runOfS, tools, coordinator };
}

/** The task session as the run's completion saves it (workspaces.ts attach step, with the run's audience record). */
async function savedBy(companyId: string, runId: string, runtime: Runtime) {
  await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, runId));
  return attachPaperclipSessionMetadataToSessionParams({ sessionId: `thread-${runId}` }, null,
    { aiCredentialIdentity: runtime.sessionIdentity } as never,
    await sharedAudienceForSave(db, { companyId, runId, carry: { continued: false, previous: null } }));
}

/** The session decision as session-preparation.ts makes it for a Runner run placed on its host. */
async function continues(companyId: string, saved: Record<string, unknown> | null, lastRunId: string, runtime: Runtime, person: string) {
  return (await managedAiTaskSessionCompatible(db, { companyId, responsibleUserId: person, sessionParams: saved, lastRunId,
    managedAiRuntime: runtime, explicitResume: null, portableTask: false, readsCounted: true,
    ...await trackedNativeSession(db, lastRunId),
  } as Parameters<typeof managedAiTaskSessionCompatible>[1])).compatible;
}

type Found = { tasks: Array<{ id: string; title?: string; description?: string | null }> };

describe("shared AI connection: another person's private task never reaches the next writer", () => {
  it("RED: carol's run finds her private task X while working on shared S; dave is refused the conversation, carol keeps it", async () => {
    const f = await company();
    const marker = `private-marker-${randomUUID().slice(0, 8)}`;
    const privateId = randomUUID();
    await db.insert(issues).values({ id: privateId, companyId: f.companyId, title: `Carol's offer letter ${marker}`,
      description: `Salary note ${marker}`, status: "todo", visibility: "private", privacyRootIssueId: privateId,
      responsibleUserId: f.carol, assigneeAgentId: f.agentId });
    const carolsRun = await f.runOfS(f.carol);
    const found = await f.tools(carolsRun.id).execute({ tool: "search_tasks", callId: randomUUID(), arguments: { query: marker } }) as Found;
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const saved = await savedBy(f.companyId, carolsRun.id, c);
    // Dave's own run of S, searching the same words, is not shown X: X is carol's alone.
    const davesRun = await f.runOfS(f.dave);
    const davesSearch = await f.tools(davesRun.id).execute({ tool: "search_tasks", callId: randomUUID(), arguments: { query: marker } }) as Found;
    const observed = {
      carolsSearchFoundX: found.tasks.some(task => task.id === privateId),
      davesSearchFoundX: davesSearch.tasks.some(task => task.id === privateId),
      daveContinues: await continues(f.companyId, saved, carolsRun.id, d, f.dave),
      carolContinues: await continues(f.companyId, saved, carolsRun.id, c, f.carol),
    };
    console.log("OBS private-search", JSON.stringify(observed));
    expect(observed).toEqual({ carolsSearchFoundX: true, davesSearchFoundX: false, daveContinues: false, carolContinues: true });
  }, 60_000);

  it("RED: the read stays counted for good: a later clean run of the same conversation does not clear it", async () => {
    const f = await company();
    const marker = `counted-marker-${randomUUID().slice(0, 8)}`;
    const privateId = randomUUID();
    await db.insert(issues).values({ id: privateId, companyId: f.companyId, title: `Carol's offer letter ${marker}`,
      description: `Salary note ${marker}`, status: "todo", visibility: "private", privacyRootIssueId: privateId,
      responsibleUserId: f.carol, assigneeAgentId: f.agentId });
    const carolsRun = await f.runOfS(f.carol);
    const found = await f.tools(carolsRun.id).execute({ tool: "search_tasks", callId: randomUUID(), arguments: { query: marker } }) as Found;
    expect(found.tasks.some(task => task.id === privateId)).toBe(true);
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const first = await savedBy(f.companyId, carolsRun.id, c);
    // carol's next turn continues her own conversation and reads nothing person-scoped.
    const nextRun = await f.runOfS(f.carol);
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, nextRun.id));
    const previous = (first as Record<string, unknown>).paperclipSharedAudience as never;
    const second = attachPaperclipSessionMetadataToSessionParams({ sessionId: `thread-${carolsRun.id}` }, null,
      { aiCredentialIdentity: c.sessionIdentity } as never,
      await sharedAudienceForSave(db, { companyId: f.companyId, runId: nextRun.id, carry: { continued: true, previous } }));
    const observed = {
      daveContinuesAfterFirst: await continues(f.companyId, first, carolsRun.id, d, f.dave),
      daveContinuesAfterSecond: await continues(f.companyId, second, nextRun.id, d, f.dave),
      carolContinues: await continues(f.companyId, second, nextRun.id, c, f.carol),
    };
    console.log("OBS carried", JSON.stringify(observed));
    expect(observed).toEqual({ daveContinuesAfterFirst: false, daveContinuesAfterSecond: false, carolContinues: true });
  }, 60_000);

  it("RED: a read through the hidden coordinator (task history, answered as carol) marks the run the same way", async () => {
    const f = await company();
    const carolsRun = await f.runOfS(f.carol);
    const read = await f.coordinator(carolsRun.id).dispatch({ callId: randomUUID(), operationId: "get_task_history", input: { limit: 5 },
      correlation: { runId: carolsRun.id, normalizedSessionId: randomUUID(), turnId: "history", itemId: "history" } });
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const saved = await savedBy(f.companyId, carolsRun.id, c);
    const observed = { read: (read as { ok?: boolean }).ok === true,
      daveContinues: await continues(f.companyId, saved, carolsRun.id, d, f.dave),
      carolContinues: await continues(f.companyId, saved, carolsRun.id, c, f.carol) };
    console.log("OBS coordinator", JSON.stringify(observed));
    expect(observed).toEqual({ read: true, daveContinues: false, carolContinues: true });
  }, 60_000);

  it("RED: a record written before reads were counted (version 2) is not evidence: the conversation stays carol's", async () => {
    const f = await company();
    const carolsRun = await f.runOfS(f.carol);
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const saved = await savedBy(f.companyId, carolsRun.id, c) as Record<string, unknown>;
    const older = { ...saved, paperclipSharedAudience: { version: 2, runId: carolsRun.id, persons: [f.carol], historyKnown: true } };
    const observed = {
      daveContinues: await continues(f.companyId, older, carolsRun.id, d, f.dave),
      carolContinues: await continues(f.companyId, older, carolsRun.id, c, f.carol),
    };
    console.log("OBS version-2", JSON.stringify(observed));
    expect(observed).toEqual({ daveContinues: false, carolContinues: true });
  }, 60_000);

  it("RED: context prepared through carol's own access (a referenced project's workspace) marks the run; dave is refused", async () => {
    const f = await company();
    const carolsRun = await f.runOfS(f.carol);
    // heartbeat.ts calls this once the run's workspaces and skills are prepared.
    const personalUse = await import("../services/managed-ai-session-personal-use.js") as Record<string, unknown>;
    const record = personalUse.recordPreparedPersonScopedContext as (db: unknown, input: Record<string, unknown>) => Promise<void>;
    await record(db, { companyId: f.companyId, runId: carolsRun.id, skillKeys: [], referencedProjectIds: [randomUUID()] });
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const saved = await savedBy(f.companyId, carolsRun.id, c);
    const observed = { daveContinues: await continues(f.companyId, saved, carolsRun.id, d, f.dave),
      carolContinues: await continues(f.companyId, saved, carolsRun.id, c, f.carol) };
    console.log("OBS prepared", JSON.stringify(observed));
    expect(observed).toEqual({ daveContinues: false, carolContinues: true });
  }, 60_000);

  // What must still work: a conversation whose runs read nothing through a person's own permissions still continues for
  // another person (the people list and the agent's identity are the same for everyone in the company).
  it("a conversation with only person-agnostic reads still continues for dave", async () => {
    const f = await company();
    const carolsRun = await f.runOfS(f.carol);
    const tools = f.tools(carolsRun.id);
    await tools.execute({ tool: "get_identity", callId: randomUUID(), arguments: {} }).catch(() => undefined);
    await tools.execute({ tool: "list_people", callId: randomUUID(), arguments: { limit: 50 } }).catch(() => undefined);
    const personalUse = await import("../services/managed-ai-session-personal-use.js") as Record<string, unknown>;
    const record = personalUse.recordPreparedPersonScopedContext as ((db: unknown, input: Record<string, unknown>) => Promise<void>) | undefined;
    await record?.(db, { companyId: f.companyId, runId: carolsRun.id, skillKeys: [], referencedProjectIds: [] });
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const saved = await savedBy(f.companyId, carolsRun.id, c);
    const observed = { daveContinues: await continues(f.companyId, saved, carolsRun.id, d, f.dave),
      carolContinues: await continues(f.companyId, saved, carolsRun.id, c, f.carol) };
    console.log("OBS agnostic", JSON.stringify(observed));
    expect(observed).toEqual({ daveContinues: true, carolContinues: true });
  }, 60_000);
});
