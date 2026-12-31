import { createHash, randomUUID } from "node:crypto";
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, onTestFinished, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, companyMemberships, principalPermissionGrants, completionContracts, goals, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { heartbeatService } from "../heartbeat.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

// A runner's call_api mutation whose outcome the runner never learned, retried by a later run.
// Real database, real app, routes and middleware over real HTTP; the test stands in only for the
// runner process that calls the server's tool authority, and for the network between them.

const COMMENT = "POST /api/issues/{id}/comments";
const GOAL = "POST /api/companies/{companyId}/goals";
const callKey = (callId: string) => createHash("sha256").update(callId).digest("hex");

type Fixture = Awaited<ReturnType<Awaited<ReturnType<typeof startRunnerApiTestServer>>["fixture"]>>;
type Result = Record<string, any>;
type TestDb = Awaited<ReturnType<typeof startRunnerApiTestServer>>["db"];

/** The comment route fails after its commit, for one run: the database refuses that run's comment activity row, which
 * the route writes after the comment commits, with the error a full disk gives. The route answers 500; the comment stays. */
async function failAfterCommentCommit(db: TestDb, runId: string, post: () => Promise<Result>) {
  await db.execute(sql.raw(`create or replace function refuse_comment_activity() returns trigger language plpgsql as $$
    begin raise exception 'could not extend file' using errcode = '53100'; end $$`));
  await db.execute(sql.raw(`create trigger refuse_comment_activity before insert on activity_log for each row
    when (new.action = 'issue.comment_added' and new.run_id = '${runId}') execute function refuse_comment_activity()`));
  try { return await post(); }
  finally { await db.execute(sql.raw("drop trigger refuse_comment_activity on activity_log")); }
}

describe("an uncertain runner API call across a retry", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const saved = {
    jwt: process.env.PAPERCLIP_AGENT_JWT_SECRET,
    masterKey: process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE,
    tools: process.env.PAPERCLIP_RUNNER_API_TOOLS_ENABLED,
    toolCompanies: process.env.PAPERCLIP_RUNNER_API_TOOLS_COMPANY_IDS,
  };
  const restore = (name: string, value: string | undefined) => {
    if (value === undefined) delete process.env[name];
    else process.env[name] = value;
  };
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    delete process.env.PAPERCLIP_RUNNER_API_TOOLS_ENABLED;
    delete process.env.PAPERCLIP_RUNNER_API_TOOLS_COMPANY_IDS;
    server = await startRunnerApiTestServer();
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = join(server.root, "master.key");
  }, 60_000);
  afterAll(async () => {
    try { await server?.close(); }
    finally {
      restore("PAPERCLIP_AGENT_JWT_SECRET", saved.jwt);
      restore("PAPERCLIP_SECRETS_MASTER_KEY_FILE", saved.masterKey);
      restore("PAPERCLIP_RUNNER_API_TOOLS_ENABLED", saved.tools);
      restore("PAPERCLIP_RUNNER_API_TOOLS_COMPANY_IDS", saved.toolCompanies);
    }
  });

  const call = (authority: PaperclipRunnerToolAuthority, callId: string, operationId: string, pathParams: Record<string, string>, body?: unknown) =>
    authority.execute({ tool: "call_api", callId, arguments: { operationId, pathParams, ...(body === undefined ? {} : { body }) } }) as Promise<Result>;
  const comment = (authority: PaperclipRunnerToolAuthority, callId: string, id: string, body: string) => call(authority, callId, COMMENT, { id }, { body });
  /** Read back through the real route. */
  const commentsOn = async (authority: PaperclipRunnerToolAuthority, id: string) => {
    const read = await call(authority, randomUUID(), "GET /api/issues/{id}/comments", { id });
    expect(read).toMatchObject({ ok: true, status: 200 });
    return (read.data as Array<{ body: string }>).map(entry => entry.body);
  };
  const runAuthority = (fixture: Fixture, runId: string, apiUrl = fixture.apiUrl) =>
    new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, runId, apiUrl });
  const finish = (runId: string) => server.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
  /** A later run on the task: a retry of `retryOf` (its recovery chain), or an unrelated run. */
  async function laterRun(fixture: Fixture, retryOf: string | null) {
    const id = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id, companyId: fixture.companyId, agentId: fixture.agentId, status: "running",
      runtimeMode: "native", nativeIssueId: fixture.issueId, retryOfRunId: retryOf, invocationSource: retryOf ? "automation" : "assignment",
      contextSnapshot: { issueId: fixture.issueId } });
    await server.db.update(issues).set({ executionRunId: id }).where(eq(issues.id, fixture.issueId));
    return { id, authority: runAuthority(fixture, id) };
  }
  /** Task identifiers as the server issues them (prefix in capitals), so the issues routes resolve them. */
  async function identifiers(fixture: Fixture) {
    await server.db.update(issues).set({ identifier: sql`upper(${issues.identifier})` }).where(eq(issues.companyId, fixture.companyId));
    const rows = await server.db.select({ id: issues.id, identifier: issues.identifier }).from(issues).where(eq(issues.companyId, fixture.companyId));
    return Object.fromEntries(rows.map(row => [row.id, row.identifier!]));
  }
  const activity = (runId: string, action: string, callId: string) => server.db.select({ details: activityLog.details }).from(activityLog)
    .where(and(eq(activityLog.runId, runId), eq(activityLog.action, action), sql`${activityLog.details}->>'callKey' = ${callKey(callId)}`));
  /** Waits for the server's own record that a request reached it, before its route ran. */
  const arrived = (runId: string, callId: string) =>
    vi.waitFor(async () => expect(await activity(runId, "runner.api_received", callId)).toHaveLength(1), { timeout: 10_000, interval: 25 });
  /** Holds a database lock in its own transaction until released, so a route that needs it waits there. */
  async function hold(lock: (tx: Parameters<Parameters<typeof server.db.transaction>[0]>[0]) => Promise<unknown>) {
    let release!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    let held!: () => void;
    const isHeld = new Promise<void>(resolve => { held = resolve; });
    const done = server.db.transaction(async tx => { await lock(tx); held(); await released; });
    onTestFinished(() => { release(); return done; });
    await Promise.race([isHeld, done]);
    return async () => { release(); await done; };
  }
  /** A loopback port nobody listens on: the listener is really closed before it is used. */
  async function closedLoopbackUrl() {
    const probe = createServer();
    await new Promise<void>(resolve => probe.listen(0, "127.0.0.1", resolve));
    const { port } = probe.address() as AddressInfo;
    await new Promise<void>(resolve => probe.close(() => resolve()));
    return `http://127.0.0.1:${port}`;
  }
  /** A loopback relay to the real server that keeps each request in transit until it is let through. */
  async function delayingRelay(target: string) {
    const { port: targetPort } = new URL(target);
    const waiting: Socket[] = [];
    const sockets = new Set<Socket>();
    const answered: Buffer[] = [];
    let connected!: () => void;
    const firstConnection = new Promise<void>(resolve => { connected = resolve; });
    // A paused socket keeps the request's bytes unread until it is piped on.
    const relay = createServer({ pauseOnConnect: true }, client => { sockets.add(client); waiting.push(client); connected(); });
    await new Promise<void>(resolve => relay.listen(0, "127.0.0.1", resolve));
    const { port } = relay.address() as AddressInfo;
    return {
      url: `http://127.0.0.1:${port}`,
      firstConnection,
      /** What the server sent back, as it passed through. */
      answer: () => Buffer.concat(answered).toString("latin1"),
      letThrough() {
        for (const client of waiting.splice(0)) {
          const upstream = connect(Number(targetPort), "127.0.0.1", () => { client.pipe(upstream).pipe(client); });
          sockets.add(upstream);
          upstream.on("data", chunk => answered.push(chunk));
          client.on("error", () => upstream.destroy());
          upstream.on("error", () => client.destroy());
        }
      },
      close: () => new Promise<void>(resolve => { relay.close(() => resolve()); for (const socket of sockets) socket.destroy(); }),
    };
  }

  it("recovers completed hire_agent receipts without repeating the write", async () => {
    const f = await server.fixture({ disableWakeOnDemand: true, conversation: true });
    const { companyId, agentId } = f;
    // Native hires inherit the caller's stored choices, not a model default.
    await server.db.update(agents).set({
      adapterConfig: sql`${agents.adapterConfig} || '{"model":"gpt-5.4","modelReasoningEffort":"medium"}'::jsonb`,
    }).where(eq(agents.id, agentId));
    await server.db.insert(companyMemberships).values({
      companyId, principalType: "agent", principalId: agentId, membershipRole: "member", status: "active",
    });
    await server.db.insert(principalPermissionGrants).values([
      { companyId, principalType: "agent", principalId: agentId, permissionKey: "agents:create" },
      { companyId, principalType: "user", principalId: f.responsibleUserId!, permissionKey: "agents:create" },
    ]);

    const hire = { tool: "hire_agent", callId: randomUUID(), arguments: { name: "Receipt helper", instructions: "Read the report." } };
    const result = await f.authority.execute(hire);
    expect(result).toMatchObject({ ok: true, status: 201, apiOperationId: "POST /api/companies/{companyId}/agent-hires" });
    const effects = async () => {
      const rows = await server.db.select({ id: agents.id, config: agents.adapterConfig }).from(agents)
        .where(and(eq(agents.companyId, companyId), eq(agents.name, hire.arguments.name)));
      const snapshot = await f.snapshot();
      return { rows, approvals: snapshot.approvals, calls: snapshot.activity.filter(row => row.action === "runner.api_called") };
    };
    const before = await effects();
    expect(before.rows).toHaveLength(1);
    expect(before.rows[0]!.config).toMatchObject({ model: "gpt-5.4", modelReasoningEffort: "medium" });
    expect(before.calls).toHaveLength(1);
    const reopened = new PaperclipRunnerToolAuthority(server.db, f.authority.binding);
    expect(await reopened.recover(hire)).toEqual({ result });
    expect(await reopened.recover({ ...hire, arguments: { ...hire.arguments, name: "Different helper" } })).toBeNull();
    expect(await effects()).toEqual(before);
  });

  it("lets the retry make a call that never reached the server", async () => {
    const fixture = await server.fixture();
    const source = runAuthority(fixture, fixture.runId, await closedLoopbackUrl());
    const first = await comment(source, "status-comment", fixture.issueId, "Status: the import is half done.");
    expect(first).toMatchObject({ ok: false, status: null, outcome: "unknown" });
    expect(await activity(fixture.runId, "runner.api_received", "status-comment")).toEqual([]);
    await finish(fixture.runId);
    const retry = await laterRun(fixture, fixture.runId);
    const second = await comment(retry.authority, "status-comment-again", fixture.issueId, "Status: the import is half done.");
    expect({ second, comments: await commentsOn(retry.authority, fixture.issueId) })
      .toEqual({ second: expect.objectContaining({ ok: true, status: 201 }), comments: ["Status: the import is half done."] });
    // The not-sent decision is durable, so the server refuses that request if it ever arrives.
    expect(await activity(fixture.runId, "runner.api_released", "status-comment")).toEqual([{ details: { callKey: callKey("status-comment") } }]);
    expect(first.transportError).toBe("ECONNREFUSED");
  });

  it("refuses the retry while a call that reached the server has no result, however the target is spelled", async () => {
    const fixture = await server.fixture();
    const identifier = (await identifiers(fixture))[fixture.blockerId]!;
    const releaseIssue = await hold(tx => tx.select({ id: issues.id }).from(issues).where(eq(issues.id, fixture.blockerId)).for("update"));
    const releaseGoals = await hold(tx => tx.execute(sql`lock table ${goals} in exclusive mode`));
    const posted = comment(fixture.authority, "dependency-note", fixture.blockerId, "Waiting on the schema change.");
    const created = call(fixture.authority, "goal", GOAL, {}, { title: "Ship the importer" });
    await arrived(fixture.runId, "dependency-note");
    await arrived(fixture.runId, "goal");
    expect(await activity(fixture.runId, "runner.api_completed", "dependency-note")).toEqual([]);
    expect(await activity(fixture.runId, "runner.api_completed", "goal")).toEqual([]);
    await finish(fixture.runId);
    const retry = await laterRun(fixture, fixture.runId);
    const attempts = [
      comment(retry.authority, "same-spelling", fixture.blockerId, "Waiting on the schema change."),
      comment(retry.authority, "identifier", identifier, "Waiting on the schema change."),
      comment(retry.authority, "lowercase-identifier", identifier.toLowerCase(), "Waiting on the schema change."),
      comment(retry.authority, "uppercase-uuid", fixture.blockerId.toUpperCase(), "Waiting on the schema change."),
      call(retry.authority, "goal-company-given", GOAL, { companyId: fixture.companyId }, { title: "Ship the importer" }),
      call(retry.authority, "goal-company-omitted", GOAL, {}, { title: "Ship the importer" }),
    ];
    for (const attempt of attempts) {
      expect(await attempt).toMatchObject({ ok: false, status: null, error: "api_outcome_unknown", outcome: "unknown", priorRunId: fixture.runId });
    }
    await releaseIssue();
    await releaseGoals();
    // The earlier run has ended, so it never learns what the server did.
    expect(await posted).toMatchObject({ ok: false, status: null, outcome: "unknown" });
    expect(await created).toMatchObject({ ok: false, status: null, outcome: "unknown" });
    expect(await commentsOn(retry.authority, fixture.blockerId)).toEqual(["Waiting on the schema change."]);
    const read = await call(retry.authority, randomUUID(), "GET /api/companies/{companyId}/goals", {});
    expect((read.data as Array<{ title: string }>).filter(goal => goal.title === "Ship the importer")).toHaveLength(1);
  });

  it("names the earlier run and what lifts the refusal, without repeating the call", async () => {
    const fixture = await server.fixture();
    const releaseIssue = await hold(tx => tx.select({ id: issues.id }).from(issues).where(eq(issues.id, fixture.blockerId)).for("update"));
    const secret = `private-${randomUUID()}`;
    const posted = comment(fixture.authority, "private-note", fixture.blockerId, secret);
    await arrived(fixture.runId, "private-note");
    await finish(fixture.runId);
    const retry = await laterRun(fixture, fixture.runId);
    const refusal = await comment(retry.authority, "private-note-again", fixture.blockerId, secret);
    await releaseIssue();
    expect(await posted).toMatchObject({ outcome: "unknown" });
    expect(refusal).toEqual({ ok: false, status: null, error: "api_outcome_unknown", outcome: "unknown", priorRunId: fixture.runId,
      guidance: expect.any(String), apiOperationId: undefined });
    const text = JSON.stringify(refusal);
    for (const stored of [fixture.blockerId, secret]) expect(text).not.toContain(stored);
    expect(refusal.guidance).toContain("Reading the current state does not lift this");
    expect(refusal.guidance).toContain("when that run has ended with no record that the call reached the server");
    expect(refusal.guidance).toContain("a board user comments on or changes this task after that run ended");
    // The run's receipts keep a digest of the target, never the target itself.
    const [run] = await server.db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
    const receipts = JSON.stringify((run!.resultJson as Result).apiToolReceipts);
    expect(receipts).not.toContain(fixture.blockerId);
    expect(receipts).toMatch(/"targetDigest":"[0-9a-f]{64}"/);
  });

  it("retries a rolled-back arrival transaction without repeating the comment", async () => {
    const fixture = await server.fixture();
    const name = `arrival_${fixture.runId.replaceAll("-", "")}`;
    // A sequence advances even on rollback. Each failed insert aborts the whole
    // transaction, so retrying the statement on that connection cannot pass.
    await server.db.execute(sql.raw(`
      create sequence ${name};
      create function ${name}() returns trigger language plpgsql as $$
      begin
        case nextval('${name}')
          when 1 then raise exception 'lock unavailable' using errcode = '55P03';
          when 2 then raise exception 'deadlock victim' using errcode = '40P01';
          when 3 then raise exception 'serialization failure' using errcode = '40001';
          else return new;
        end case;
      end $$;
      create trigger ${name} before insert on activity_log for each row
        when (new.action = 'runner.api_received' and new.run_id = '${fixture.runId}') execute function ${name}()`));
    try {
      const posted = await comment(fixture.authority, "contended", fixture.blockerId, "One copy.");
      const [attempts] = await server.db.execute<{ count: number }>(sql.raw(`select last_value::int as count from ${name}`));
      expect({ attempts: attempts?.count, status: posted.status }).toEqual({ attempts: 4, status: 201 });
      expect(await activity(fixture.runId, "runner.api_received", "contended")).toHaveLength(1);
      expect(await commentsOn(fixture.authority, fixture.blockerId)).toEqual(["One copy."]);
    } finally {
      await server.db.execute(sql.raw(`drop trigger ${name} on activity_log; drop function ${name}(); drop sequence ${name}`));
    }
  });

  it("admits a call whose run finishes as the arrival marker commits, and fences its retry", async () => {
    const fixture = await server.fixture();
    const releaseIssue = await hold(tx => tx.select({ id: issues.id }).from(issues).where(eq(issues.id, fixture.blockerId)).for("update"));
    const secret = `private-${randomUUID()}`;
    const callId = "finish-on-arrival";
    const suffix = fixture.runId.replaceAll("-", "");
    const trigger = `finish_run_on_arrival_${suffix}`;
    // A finish that commits with the arrival marker, after the marker row is inserted. A finish
    // racing the middleware's decision can land in this window; the middleware must not turn a
    // committed arrival marker into a 409 refusal.
    await server.db.execute(sql.raw(`create function ${trigger}() returns trigger language plpgsql as $$
      begin update heartbeat_runs set status = 'failed', finished_at = now() where id = new.run_id; return new; end $$`));
    await server.db.execute(sql.raw(`create trigger ${trigger} after insert on activity_log for each row
      when (new.action = 'runner.api_received' and new.run_id = '${fixture.runId}' and new.details->>'callKey' = '${callKey(callId)}')
      execute function ${trigger}()`));
    try {
      const posted = comment(fixture.authority, callId, fixture.blockerId, secret);
      await arrived(fixture.runId, callId);
      const retry = await laterRun(fixture, fixture.runId);
      // Wait until the request either completed with the base's 409 refusal or reached its route and
      // waits on the held issue row. On the base the first happens; with the middleware's row lock,
      // the second does.
      await vi.waitFor(async () => {
        const completed = await activity(fixture.runId, "runner.api_completed", callId);
        const [waiting] = await server.db.execute<{ waiting: boolean }>(sql`select exists(select 1 from pg_stat_activity
          where datname = current_database() and wait_event_type = 'Lock' and cardinality(pg_blocking_pids(pid)) > 0
            and query like '%from "issues"%' and query like '%for update%') as waiting`);
        expect(completed.length > 0 || Boolean(waiting?.waiting)).toBe(true);
      }, { timeout: 10_000, interval: 25 });
      const refusedBeforeRoute = (await activity(fixture.runId, "runner.api_completed", callId)).length > 0;
      if (refusedBeforeRoute) await releaseIssue(); // let the base's retry answer so this fails on the assertion, not by lock wait
      const refusal = await comment(retry.authority, `${callId}-again`, fixture.blockerId, secret);
      if (!refusedBeforeRoute) await releaseIssue();
      expect(refusal).toMatchObject({ ok: false, status: null, error: "api_outcome_unknown", outcome: "unknown", priorRunId: fixture.runId });
      expect(await posted).toMatchObject({ outcome: "unknown" });
    } finally {
      await server.db.execute(sql.raw(`drop trigger if exists ${trigger} on activity_log`));
      await server.db.execute(sql.raw(`drop function if exists ${trigger}()`));
    }
  });

  it("does not let an uncertain comment on one task fence a comment on another", async () => {
    const fixture = await server.fixture();
    const own = (await identifiers(fixture))[fixture.issueId]!;
    const releaseIssue = await hold(tx => tx.select({ id: issues.id }).from(issues).where(eq(issues.id, fixture.blockerId)).for("update"));
    const posted = comment(fixture.authority, "on-dependency", fixture.blockerId, "Dependency note.");
    await arrived(fixture.runId, "on-dependency");
    await finish(fixture.runId);
    const retry = await laterRun(fixture, fixture.runId);
    // Named by its identifier: the target resolves to the task's UUID, so it is proven distinct.
    expect(await comment(retry.authority, "on-own-task", own, "Own task note.")).toMatchObject({ ok: true, status: 201 });
    expect(await comment(retry.authority, "on-dependency-again", fixture.blockerId, "Dependency note."))
      .toMatchObject({ error: "api_outcome_unknown", priorRunId: fixture.runId });
    await releaseIssue();
    expect(await posted).toMatchObject({ outcome: "unknown" });
    expect(await commentsOn(retry.authority, fixture.issueId)).toEqual(["Own task note."]);
    expect(await commentsOn(retry.authority, fixture.blockerId)).toEqual(["Dependency note."]);
  });

  it("lets an earlier run outside the retry chain fence a retry on the same target only", async () => {
    const fixture = await server.fixture();
    expect(await failAfterCommentCommit(server.db, fixture.runId, () => comment(fixture.authority, "plan-a", fixture.blockerId, "Plan A.")))
      .toMatchObject({ ok: false, status: 500, outcome: "unknown" });
    await finish(fixture.runId);
    // A later run on the task that is not a retry of it fails, and its own retry has no edge back to the call.
    const unrelated = await laterRun(fixture, null);
    await finish(unrelated.id);
    const retry = await laterRun(fixture, unrelated.id);
    const again = await comment(retry.authority, "plan-a-again", fixture.blockerId, "Plan A.");
    // Its own task is a target proven distinct from the uncertain one.
    const own = await comment(retry.authority, "own-note", fixture.issueId, "Own note.");
    expect({ again, own, onTarget: await commentsOn(retry.authority, fixture.blockerId), onOwn: await commentsOn(retry.authority, fixture.issueId) })
      .toEqual({ again: expect.objectContaining({ ok: false, status: null, error: "api_outcome_unknown", priorRunId: fixture.runId }),
        own: expect.objectContaining({ ok: true, status: 201 }), onTarget: ["Plan A."], onOwn: ["Own note."] });
  });

  it.each(["finished", "released"] as const)("refuses a late request whose run is %s before its route runs", async state => {
    const fixture = await server.fixture();
    const relay = await delayingRelay(fixture.apiUrl);
    try {
      const source = runAuthority(fixture, fixture.runId, relay.url);
      const late = comment(source, "late-comment", fixture.issueId, "Late note.");
      await relay.firstConnection;
      await finish(fixture.runId);
      const retry = await laterRun(fixture, fixture.runId);
      if (state === "released") {
        // The retry settles the call as not sent and makes it itself; the earlier run is then resumed.
        expect(await comment(retry.authority, "late-comment-again", fixture.issueId, "Late note.")).toMatchObject({ ok: true, status: 201 });
        expect(await activity(fixture.runId, "runner.api_released", "late-comment")).toHaveLength(1);
        await server.db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, fixture.runId));
      }
      relay.letThrough();
      expect(await late).toMatchObject({ ok: false, status: null, outcome: "unknown" });
      if (state === "finished") {
        // The run's key is over with the run: the request does not come as far as its marker, and the call stays free for a retry.
        expect(relay.answer()).toMatch(/^HTTP\/1\.1 401 /);
        expect(await activity(fixture.runId, "runner.api_received", "late-comment")).toEqual([]);
        expect(await commentsOn(retry.authority, fixture.issueId)).toEqual([]);
        expect(await comment(retry.authority, "late-comment-again", fixture.issueId, "Late note.")).toMatchObject({ ok: true, status: 201 });
        expect(await commentsOn(retry.authority, fixture.issueId)).toEqual(["Late note."]);
        return;
      }
      expect(relay.answer()).toMatch(/^HTTP\/1\.1 409 [\s\S]*"code":"runner_call_run_finished"/);
      // The request arrived (its marker is there), and the server recorded the refusal, not a route's result.
      expect(await activity(fixture.runId, "runner.api_received", "late-comment")).toHaveLength(1);
      {
        // The release was decided while the call had not arrived; it arrived after the release and was refused.
        const at = async (action: string) => (await server.db.select({ createdAt: activityLog.createdAt }).from(activityLog).where(and(
          eq(activityLog.runId, fixture.runId), eq(activityLog.action, action), sql`${activityLog.details}->>'callKey' = ${callKey("late-comment")}`)))[0]!.createdAt;
        expect((await at("runner.api_released")).getTime()).toBeLessThan((await at("runner.api_received")).getTime());
      }
      await vi.waitFor(async () => expect(await activity(fixture.runId, "runner.api_completed", "late-comment"))
        .toEqual([{ details: { callKey: callKey("late-comment"), status: 409 } }]), { timeout: 10_000, interval: 25 });
      expect(await commentsOn(retry.authority, fixture.issueId)).toEqual(["Late note."]);
    } finally { await relay.close(); }
  });

  it("refuses a call only for a release recorded in the run's own company", async () => {
    const fixture = await server.fixture();
    const release = (companyId: string, callId: string) => server.db.insert(activityLog).values({ companyId, actorId: "system",
      runId: fixture.runId, action: "runner.api_released", entityType: "heartbeat_run", entityId: fixture.runId, details: { callKey: callKey(callId) } });
    // A release for one call key under another company, and one for another call key under the run's own company.
    await release(fixture.foreignCompanyId, "foreign-release");
    await release(fixture.companyId, "own-release");
    const foreign = await comment(fixture.authority, "foreign-release", fixture.issueId, "After a release elsewhere.");
    const own = await comment(fixture.authority, "own-release", fixture.issueId, "After a release here.");
    expect({ foreign, own, comments: await commentsOn(fixture.authority, fixture.issueId) }).toEqual({
      foreign: expect.objectContaining({ ok: true, status: 201 }), own: expect.objectContaining({ ok: false, status: 409 }),
      comments: ["After a release elsewhere."] });
  });
});

// A run the server promotes from a waiting message has no recovery edge to the run before it, and a person's
// Retry of the promoted run reaches only the promoted run. The earlier run's uncertain call must still fence.
describe("an uncertain runner API call before a promoted run and a person's Retry", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const names = ["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_SECRETS_MASTER_KEY_FILE", "PAPERCLIP_RUNNER_API_TOOLS_ENABLED",
    "PAPERCLIP_RUNNER_API_TOOLS_COMPANY_IDS"] as const;
  const saved = Object.fromEntries(names.map(name => [name, process.env[name]]));
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    delete process.env.PAPERCLIP_RUNNER_API_TOOLS_ENABLED;
    delete process.env.PAPERCLIP_RUNNER_API_TOOLS_COMPANY_IDS;
    server = await startRunnerApiTestServer({ humanSessions: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = join(server.root, "master.key");
  }, 60_000);
  afterAll(async () => {
    try { await server?.close(); }
    finally { for (const name of names) { if (saved[name] === undefined) delete process.env[name]; else process.env[name] = saved[name]; } }
  });

  it("refuses the same comment to a person's Retry of a promoted run, and reading back shows one", async () => {
    const fixture = await server.fixture({ connectionScenario: "fresh" });
    const cookie = await server.humanSession(fixture.userId!);
    const asPerson = (method: "GET" | "POST", path: string, body?: unknown) => fetch(`${server.apiUrl}/api${path}`, { method,
      headers: { "content-type": "application/json", cookie, origin: server.apiUrl }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const note = "Handoff: the importer needs one more pass.";
    const postNote = (runId: string, callId: string) => new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, runId })
      .execute({ tool: "call_api", callId, arguments: { operationId: COMMENT, pathParams: { id: fixture.issueId }, body: { body: note } } }) as Promise<Result>;
    /** Read back through the real route, as the person. */
    const notes = async () => ((await (await asPerson("GET", `/issues/${fixture.issueId}/comments`)).json()) as Array<{ body: string }>)
      .map(entry => entry.body).filter(body => body === note);
    const run = async (id: string) => (await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;

    // A's comment commits, then the route's work after the commit fails, so the route answers 500 and A cannot know it applied.
    const first = await failAfterCommentCommit(server.db, fixture.runId, () => postNote(fixture.runId, "handoff"));
    expect(first).toMatchObject({ ok: false, status: 500, outcome: "unknown" });
    expect(await notes()).toEqual([note]);

    // While A runs, a person's message to the agent waits behind A's execution.
    expect((await asPerson("POST", `/issues/${fixture.issueId}/comments`, { body: "Please also check the log." })).status).toBe(201);
    // The route queues the agent's wake after it answers; wait for the server's own row.
    const waiting = await vi.waitFor(async () => {
      const [wake] = await server.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, fixture.companyId),
        eq(agentWakeupRequests.status, "deferred_issue_execution")));
      expect(wake).toBeDefined();
      return wake!;
    }, { timeout: 10_000, interval: 25 });
    // A's runner delivered its turn's result, and then its process was lost. These are the rows the server keeps for
    // an accepted result; without one, the end of a native run holds the task for reconciliation and promotes nothing.
    const [contract] = await server.db.insert(completionContracts).values({ companyId: fixture.companyId, issueId: fixture.issueId,
      revision: 1, schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] },
      canonicalSha256: randomUUID(), createdByActorType: "system", createdByActorId: "test" }).returning();
    await server.db.update(heartbeatRuns).set({ completionContractId: contract!.id }).where(eq(heartbeatRuns.id, fixture.runId));
    const [accepted] = await server.db.insert(nativeRunResults).values({ companyId: fixture.companyId, issueId: fixture.issueId,
      runId: fixture.runId, completionContractId: contract!.id, turnId: "turn-1", serverFingerprint: "test", canonicalSha256: "test",
      schemaStatus: "accepted", resultJson: { result: { ...structuredClone(CONTROL_PLANE_CONFORMANCE_RESULT), reportedWorkDisposition: "yielded",
        summary: "Posted the handoff.", completionClaim: { contractRevision: "test", objectiveSatisfied: false, criteria: [], remainingWork: [] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [] },
      terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "yielded" } } }).returning();
    await server.db.insert(nativeRunFinalizations).values({ companyId: fixture.companyId, issueId: fixture.issueId, runId: fixture.runId,
      phase: "committed", resultId: accepted!.id });

    // The server's reaper ends A and releases the task; the release promotes the waiting message into B.
    await heartbeatService(server.db).reapOrphanedRuns();
    expect(await run(fixture.runId)).toMatchObject({ status: "failed", errorCode: "process_lost" });
    const [promoted] = await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, waiting.id));
    expect(promoted).toMatchObject({ retryOfRunId: null });
    // The server starts B, and B fails: no runner can be started for it here.
    await vi.waitFor(async () => expect(await run(promoted!.id)).toMatchObject({ status: "failed", finishedAt: expect.any(Date) }),
      { timeout: 60_000, interval: 50 });

    // The agent is busy on its other task, so the person's Retry waits in the agent's queue.
    await server.db.insert(heartbeatRuns).values({ companyId: fixture.companyId, agentId: fixture.agentId, status: "running",
      runtimeMode: "native", nativeIssueId: fixture.blockerId, invocationSource: "assignment", contextSnapshot: { issueId: fixture.blockerId } });
    const pressed = await asPerson("POST", `/issues/${fixture.issueId}/retry`, { observedRunId: promoted!.id, idempotencyKey: randomUUID() });
    const receipt = await pressed.json() as { requestId: string; accepted: boolean };
    expect(pressed.status, JSON.stringify(receipt)).toBe(202);
    const retryId = await vi.waitFor(async () => {
      const [wake] = await server.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId));
      expect(wake?.runId).toEqual(expect.any(String));
      return wake!.runId!;
    }, { timeout: 10_000, interval: 25 });
    expect(await run(retryId)).toMatchObject({ status: "queued" });
    // A runner claims C: the rows its claim writes.
    await server.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), runtimeMode: "native", nativeIssueId: fixture.issueId })
      .where(eq(heartbeatRuns.id, retryId));
    await server.db.update(issues).set({ executionRunId: retryId }).where(eq(issues.id, fixture.issueId));

    const again = await postNote(retryId, "handoff-again");
    expect({ again, notes: await notes() }).toEqual({ notes: [note],
      again: expect.objectContaining({ ok: false, status: null, error: "api_outcome_unknown", outcome: "unknown", priorRunId: fixture.runId }) });
  });
});
