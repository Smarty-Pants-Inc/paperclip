// Fork-only: send_chat_message under lock contention. Upstream's
// agent-chat-messages.test.ts stays unchanged; this file uses its frame
// (runner API test server, a fresh fixture, the same message input).
//
// Every insert that references a run or an agent (run events, activity,
// comments) holds FOR KEY SHARE on that row until it commits. A writer that
// holds it and then waits for the company row the send holds must not abort
// the send: the first attempt posts once. A send that PostgreSQL rolls back
// (40P01, 40001) is replayed whole a bounded number of times; when the
// attempts run out the agent learns delivery is unconfirmed, with no SQL and
// no chat text in the answer.
import { randomBytes, randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { sql } from "drizzle-orm";
import { heartbeatRuns } from "@paperclipai/db";
import { CHAT_MESSAGE_CONTENTION_MESSAGE, CHAT_MESSAGE_TRANSACTION_ATTEMPTS, sendAgentChatMessage } from "../services/agent-chat-messages.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";

(support.supported ? describe : describe.skip)("proactive agent chat messages under lock contention", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const originalMasterKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY;
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("hex");
    server = await startRunnerApiTestServer({ humanSessions: true });
    await instanceSettingsService(server.db).updateExperimental({ enableAgentChat: true });
  }, 60_000);
  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
    if (originalMasterKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY = originalMasterKey;
  });
  const fixture = () => server.fixture({ connectionScenario: "fresh", apiToolsEnabled: false, disableWakeOnDemand: true });
  const input = { body: "## Morning review\n\nThree PRs need your review.", idempotencyKey: "morning-pr-digest" };
  const send = (f: Awaited<ReturnType<typeof fixture>>) => sendAgentChatMessage(server.db, f, input);
  const blockedBy = async (pid: number) => (await server.db.execute<{ pid: number }>(sql`select pid from pg_stat_activity
    where datname = current_database() and ${pid} = any(pg_blocking_pids(pid))`)).map(row => row.pid);

  it.each(["agent row", "run row"] as const)("posts once while a writer holding KEY SHARE on the %s waits for the send's company lock", async variant => {
    const f = await fixture();
    const otherRunId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: otherRunId, companyId: f.companyId, agentId: f.agentId,
      status: "running", responsibleUserId: f.responsibleUserId });
    const writer = await server.db.$client.reserve(), gate = await server.db.$client.reserve();
    try {
      await writer`begin`;
      // As in production, the send waits first, so it is the one PostgreSQL would abort.
      await writer`set local deadlock_timeout = '10s'`;
      const [{ pid: writerPid }] = await writer<{ pid: number }[]>`select pg_backend_pid() as pid`;
      await writer`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, stream)
        values (${f.companyId}, ${variant === "agent row" ? otherRunId : f.runId}, ${f.agentId}, 900000, 'test.key_share', 'system')`;
      // The gate holds the source task row. The send stops there holding the
      // company row, before it locks its run and agent.
      await gate`begin`;
      const [{ pid: gatePid }] = await gate<{ pid: number }[]>`select pg_backend_pid() as pid`;
      await gate`select id from issues where id = ${f.issueId} for update`;
      const delivery = f.authority.execute({ tool: "send_chat_message", arguments: input, callId: randomUUID() })
        .then(value => ({ ok: true as const, value }), (error: unknown) => ({ ok: false as const, error }));
      let sendPid = 0;
      await expect.poll(async () => (sendPid = (await blockedBy(gatePid))[0] ?? 0), { timeout: 10_000 }).toBeGreaterThan(0);
      const companyRow = writer`select id from companies where id = ${f.companyId} for no key update`
        .then(() => "granted", (error: { code?: string }) => `failed ${error.code}`);
      await expect.poll(() => blockedBy(sendPid), { timeout: 10_000 }).toContain(writerPid);
      await gate`commit`;
      // The writer gets the company row once the send commits (or is aborted).
      expect(await companyRow).toBe("granted");
      // By then the first attempt has committed the message: no abort, no replay.
      const [{ posted }] = await writer<{ posted: number }[]>`select count(*)::int as posted from issue_comments
        where company_id = ${f.companyId} and body = ${input.body}`;
      expect(posted).toBe(1);
      await writer`rollback`;
      const outcome = await delivery;
      const failure = outcome.ok ? null : outcome.error as { message?: string; cause?: { code?: string } };
      expect(failure && `${failure.cause?.code}: ${failure.message?.slice(0, 120)}`).toBeNull();
      expect(outcome.ok && outcome.value).toMatchObject({ replayed: false });
      expect((await f.snapshot()).comments.filter(c => c.body === input.body)).toHaveLength(1);
    } finally {
      await gate`rollback`.catch(() => undefined);
      await writer`rollback`.catch(() => undefined);
      gate.release();
      writer.release();
    }
  }, 30_000);

  it.each(["40P01", "40001"])("replays the whole send once PostgreSQL rolls it back with %s, and publishes only what committed", async sqlState => {
    const f = await fixture();
    const published: [unknown, unknown][] = [];
    const unsubscribe = subscribeCompanyLiveEvents(f.companyId, event => {
      if (event.type === "activity.logged") published.push([event.payload?.action, event.payload?.entityId]);
    });
    let attempts = 0;
    try {
      const receipt = (await sendAgentChatMessage(server.db, f, input, { authorizeNative: async tx => {
        if (++attempts === 1) await tx.execute(sql.raw(`do $$ begin raise exception using errcode = '${sqlState}', message = 'injected'; end $$`));
      } }))!;
      expect(attempts).toBe(2);
      expect(receipt).toMatchObject({ replayed: false });
      const snapshot = await f.snapshot();
      expect(snapshot.issues.filter(issue => issue.conversationAgentId === f.agentId).map(issue => issue.id)).toEqual([receipt.conversationId]);
      expect(snapshot.comments.map(comment => comment.id)).toEqual([receipt.commentId]);
      expect(published).toEqual([["issue.conversation_opened", receipt.conversationId], ["issue.comment_added", receipt.conversationId]]);
    } finally {
      unsubscribe();
    }
  });

  it("answers that delivery is unconfirmed when the attempts run out, before and after an earlier same-key commit, and the key posts at most once", async () => {
    const f = await fixture();
    const exhausted = async () => {
      let attempts = 0;
      const failure = await sendAgentChatMessage(server.db, f, input, { authorizeNative: async tx => {
        attempts += 1;
        await tx.execute(sql`do $$ begin raise exception using errcode = '40P01', message = 'injected deadlock'; end $$`);
      } }).then(() => null, (error: unknown) => error as Error & { status?: number; details?: unknown });
      expect(attempts).toBe(CHAT_MESSAGE_TRANSACTION_ATTEMPTS);
      expect(failure).toMatchObject({ status: 503, message: CHAT_MESSAGE_CONTENTION_MESSAGE,
        details: { code: "chat_message_unconfirmed", sqlState: "40P01", attempts: CHAT_MESSAGE_TRANSACTION_ATTEMPTS, delivery: "unconfirmed" } });
      expect(failure?.message).toMatch(/could not be confirmed.*same idempotencyKey/);
      expect(failure?.message).not.toMatch(/select|query|heartbeat_runs|deadlock|Morning review|nothing was posted|not saved/i);
    };
    // Nothing sent yet: the exhausted send saves nothing at all.
    await exhausted();
    expect((await f.snapshot()).comments).toHaveLength(0);
    expect((await f.snapshot()).issues.filter(issue => issue.conversationAgentId)).toHaveLength(0);
    expect(await send(f)).toMatchObject({ replayed: false });
    expect((await f.snapshot()).comments).toHaveLength(1);
    // An earlier send with the same key committed: the exhausted send cannot
    // see it, so it must not say nothing was posted, and the retry replays.
    await exhausted();
    expect((await f.snapshot()).comments).toHaveLength(1);
    expect(await send(f)).toMatchObject({ replayed: true });
    expect((await f.snapshot()).comments).toHaveLength(1);
  });
});
