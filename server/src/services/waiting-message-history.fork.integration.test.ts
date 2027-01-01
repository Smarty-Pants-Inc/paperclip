// Fork: a start after a crash leaves out of its history what still waits for its own turn (native-runtime/crash-start-waiting.fork.ts).
// It may name such a message only when it copied it from the start before. Any other gap still refuses the start.
// What a Stop gave back is no gap: the next turn is told of it, with a note.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { buildExecutionContinuation } from "./execution-continuation.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("the history of a start that leaves waiting messages for their own turns", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("waiting-message-history-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  /** An earlier start fell with a colleague's message. A person's own message joined its next try, which names both. */
  async function start(is: { waiting?: boolean; returned?: boolean; missing?: boolean; copied?: boolean; takenBy?: "this run" | "another run" }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), before = randomUUID(), runId = randomUUID(), first = randomUUID(), second = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Waiting messages", defaultResponsibleUserId: "board", issuePrefix: `W${companyId.replaceAll("-", "")}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "paperclip_runner", status: "idle" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", assigneeAgentId: agentId });
    const comment = { companyId, issueId, authorType: "user" as const };
    if (!is.missing) await db.insert(issueComments).values({ ...comment, id: first, authorUserId: "colleague", body: "Check April too." });
    await db.insert(issueComments).values({ ...comment, id: second, authorUserId: "board", body: "Are you there?" });
    const run = { companyId, agentId, nativeIssueId: issueId, runtimeMode: "native" as const, responsibleUserId: "board" };
    await db.insert(heartbeatRuns).values({ ...run, id: before, status: "failed", contextSnapshot: { issueId, wakeCommentIds: is.copied === false ? [] : [first] },
      resultJson: is.returned ? { personStop: { userId: "colleague", requestedAt: new Date().toISOString(), returned: [first] } } : {} });
    if (is.waiting) await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: "colleague", payload: { issueId, commentId: first, _paperclipWakeContext: { issueId, wakeCommentIds: [first] } } });
    const context = { issueId, wakeReason: "issue_commented", retryOfRunId: before, commentId: second, wakeCommentIds: [first, second], leavesWaitingMessages: true,
      ...(is.takenBy ? { parkedInputTaken: { runId: is.takenBy === "this run" ? runId : before, commentIds: [first] } } : {}) };
    await db.insert(heartbeatRuns).values({ ...run, id: runId, status: "running", retryOfRunId: before, contextSnapshot: context });
    return buildExecutionContinuation({ db, companyId, issueId, agentId, runId, context, summary: null, exposeLowTrustRaw: false })
      .then(history => history.messages.map(message => message.body), (error: Error) => error.message);
  }

  it("leaves out a message that it copied from the start before and that still waits", async () => {
    expect(await start({ waiting: true })).toEqual(["Are you there?"]);
  });

  it("keeps a message that this run has taken into its own input, although its request is still open", async () => {
    expect(await start({ waiting: true, copied: false, takenBy: "this run" })).toEqual(["Check April too.", "Are you there?"]);
  });

  it.each([["", {}], [", with its request still open", { waiting: true }]] as const)("tells a message that a Stop gave back to its author with a note%s", async (_what, is) => {
    expect(await start({ returned: true, ...is })).toEqual([expect.stringMatching(/^\[Its sender stopped this before it was read\. Don't do it .*\] Check April too\.$/), "Are you there?"]);
  });

  it.each([
    ["is not on the task", { missing: true }],
    ["still waits and was not copied from the start before", { waiting: true, copied: false }],
    ["still waits and was taken by another run", { waiting: true, copied: false, takenBy: "another run" }],
  ] as const)("refuses the start when it names a message that %s", async (_what, is) => {
    expect(await start(is)).toBe("continuation_source_context_missing");
  });
});
