import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { sql as query } from "drizzle-orm";
import { expect, it } from "vitest";
import { continueFreshInTransaction } from "../services/fresh-continuation-fallback.js";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments,
  issueRecoveryActions, issues, issueTreeHolds, nativeRunFinalizations, startEmbeddedPostgresTestDatabase, type Db,
} from "@paperclipai/db";

const root = fileURLToPath(new URL("../..", import.meta.url));
const gates = ["failure", "finalization", "workspace", "pause", "budget", "blocker", "tree", "company", "order", "settled"] as const;
const user = "receipt-reader";

async function save(db: Db, home: string, gate: typeof gates[number]) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
  const commentId = randomUUID(), requestId = randomUUID(), holdId = randomUUID();
  const started = new Date(Date.now() - 120_000), ended = new Date(Date.now() - 60_000);
  const paused = gate === "pause" || gate === "budget";
  const settled = gate === "settled" || gate === "order";
  const failed = settled || gate === "failure";
  await db.transaction(async tx => {
    await tx.insert(companies).values({ id: companyId, name: gate, issuePrefix: "RC" + companyId.slice(0, 8),
      defaultResponsibleUserId: user, status: gate === "company" ? "paused" : "active" });
    await tx.insert(companyMemberships).values({ companyId, principalId: user, principalType: "user", status: "active", membershipRole: "owner" });
    await tx.insert(agents).values({ id: agentId, companyId, name: "Reader", adapterType: "process", status: paused ? "paused" : "idle",
      pauseReason: paused ? gate === "budget" ? "budget" : "manual" : null, pausedAt: paused ? ended : null,
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('received')"], cwd: home },
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } });
    await tx.insert(issues).values({ id: issueId, companyId, title: gate, assigneeAgentId: agentId,
      status: gate === "failure" ? "in_progress" : "blocked" });
    await tx.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", runtimeMode: "native",
      nativeIssueId: issueId, createdAt: started, startedAt: started, finishedAt: ended, runtimeModeResolvedAt: started,
      responsibleUserId: user, status: failed ? "failed" : "succeeded", contextSnapshot: { issueId, skipIssueComment: true },
      errorCode: gate === "failure" ? "native_session_interrupted" : failed ? "native_execution_failed" : null,
      runnerProfileJson: gate === "workspace" || gate === "settled" ? { nativeWorkspaceFinalizationOwner: "worker" } : null });
    if (gate !== "finalization") await tx.insert(nativeRunFinalizations).values({
      runId, companyId, issueId, phase: failed ? "terminal_failure" : "committed",
    });
    if (settled || gate === "blocker") await tx.insert(issueRecoveryActions).values({
      id: holdId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog", ownerType: "board",
      status: settled ? "resolved" : "active", resolvedAt: settled ? ended : null, cause: "native_continuation_requires_reconciliation",
      fingerprint: randomUUID(), evidence: { runId }, nextAction: "Review the result.",
    });
    if (gate === "order") {
      // The first request belongs to another resumer. The release for the settled hold cannot pass it.
      await tx.insert(agentWakeupRequests).values({ companyId, agentId, status: "deferred_issue_execution", source: "issue",
        reason: "issue_execution_deferred", requestedByActorType: "user", requestedByActorId: user,
        requestedAt: new Date(started.getTime() - 1000), payload: { issueId, earlier: true } });
    }
    if (gate === "tree") await tx.insert(issueTreeHolds).values({ companyId, rootIssueId: issueId, mode: "pause" });
    await tx.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: user, body: "Please read this." });
    await tx.insert(agentWakeupRequests).values({ id: requestId, companyId, agentId, status: "deferred_issue_execution",
      source: "issue", triggerDetail: "comment", requestedByActorType: settled ? "system" : "user", requestedByActorId: settled ? null : user,
      reason: "issue_commented", requestedAt: started, updatedAt: started, payload: { issueId,
        ...(settled ? { executionWait: { reason: "execution_recovery", recoveryActionId: holdId } } : {}),
        ...(gate === "tree" ? { executionWait: { reason: "agent.not_invokable", savedAtPauseStop: true } } : {}),
        _paperclipWakeContext: { issueId, wakeReason: "issue_commented", wakeCommentIds: [commentId], wakeCommentId: commentId },
      } });
  });
  return { companyId, issueId, requestId, commentId, gate, runId };
}

async function start(env: NodeJS.ProcessEnv, children: ChildProcess[]) {
  const listener = createServer();
  listener.listen(0, "127.0.0.1");
  await once(listener, "listening");
  const { port } = listener.address() as AddressInfo;
  listener.close();
  const child = spawn(process.execPath, ["--import", "tsx", "src/index.ts"], {
    cwd: root, stdio: ["ignore", "pipe", "pipe"],
    env: { ...env, PORT: String(port), PAPERCLIP_PUBLIC_URL: "http://127.0.0.1:" + port },
  });
  children.push(child);
  await new Promise<void>((resolve, reject) => {
    child.once("error", reject);
    child.once("exit", code => reject(new Error("Server exited before startup: " + code)));
    child.stderr.resume();
    createInterface({ input: child.stdout }).on("line", line => {
      if (line.includes("Server startup recovery complete")) resolve();
    });
  });
}

async function kill(child: ChildProcess) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit");
  child.kill("SIGKILL");
  await exited;
}

it.each([1, 3])("rechecks saved inputs without repeating run completion (%i servers)", async count => {
  const temporary = await startEmbeddedPostgresTestDatabase("deferred-release-", { trackPlanning: true, maxConnections: 300 });
  const db = createDb(temporary.connectionString), sql = db.$client;
  const children: ChildProcess[] = [];
  const home = await mkdtemp(join(tmpdir(), "deferred-release-"));
  try {
    await sql`create extension if not exists pg_stat_statements`;
    await db.insert(authUsers).values({ id: user, name: "Reader", email: "reader@example.test", createdAt: new Date(), updatedAt: new Date() });
    const master = join(home, "master.key");
    await writeFile(master, randomBytes(32).toString("base64"), { mode: 0o600 });
    const env = {
      PATH: process.env.PATH, HOME: home, NODE_ENV: "test", E2E_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1",
      PAPERCLIP_HOME: home, PAPERCLIP_INSTANCE_ID: "receipt-test", PAPERCLIP_SECRETS_MASTER_KEY_FILE: master,
      PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: randomUUID() + randomUUID(),
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
      PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "local_trusted", DATABASE_URL: temporary.connectionString,
      DATABASE_PREPARED_STATEMENTS: "true", PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
      PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(temporary.connectionString).host,
      ...(count > 1 ? { PAPERCLIP_SERVER_SHARED_WORK: "2" } : {}),
    };
    for (let i = 0; i < count; i++) await start(env, children);
    const inputs: Awaited<ReturnType<typeof save>>[] = [];
    for (const gate of gates) inputs.push(await save(db, home, gate));
    const ids = inputs.map(i => i.requestId);
    const notify = async (hints: string[]) => {
      await sql`select pg_notify('paperclip_work_v1', ${JSON.stringify({
        version: 1, origin: "test", topic: "deferred-execution-receipts", hints,
      })})`;
    };
    // Observe the end of each check, not a timer. The last query identifies the interrupt recovery pass.
    const observed = async () => (await sql`
      select coalesce(sum(calls) filter (where query like 'select "heartbeat_runs"."id", "heartbeat_runs"."company_id" from "agent_wakeup_requests" inner join "heartbeat_runs" on (%"result_json"->>%::text%'),0)::int as checks,
        coalesce(sum(calls) filter (where query like 'select id from issues where company_id = %for key share'),0)::int as releases
      from pg_stat_statements where dbid=(select oid from pg_database where datname=current_database())`)[0]!;
    await sql`select pg_stat_statements_reset()`;
    await notify(inputs.map(({ companyId }) => JSON.stringify({ companyId })));
    await expect.poll(async () => (await observed()).checks, { timeout: 30_000 }).toBeGreaterThanOrEqual(inputs.length);
    const before = await observed();
    await notify(inputs.map(({ companyId, requestId }) => JSON.stringify({ companyId, requestId })));
    // The non-immediate request hint does not expedite executionWait rows.
    const plain = inputs.filter(i => !["tree", "settled", "order"].includes(i.gate));
    await expect.poll(async () => (await observed()).checks, { timeout: 30_000 }).toBeGreaterThanOrEqual(before.checks + plain.length);
    const saved = await sql`select id from agent_wakeup_requests where id=any(${ids}::uuid[]) and status='deferred_issue_execution' and run_id is null`;
    expect(saved).toHaveLength(inputs.length);
    const held = await observed();

    if (count > 1) await kill(children[0]!);
    const failure = inputs.find(i => i.gate === "failure")!;
    const hint = ({ companyId, requestId }: typeof failure) => JSON.stringify({ companyId, requestId, immediate: true });
    // A replacement owns the task when the worker sees the failed turn's only hint.
    // Wait for actual lock contention, not a guessed gap before committing the replacement.
    await db.transaction(async tx => {
      await tx.execute(query`select id from issues where id = ${failure.issueId} for update`);
      await notify([hint(failure)]);
      await expect.poll(async () => (await tx.execute(query`select exists (
        select 1 from pg_locks where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))
      ) as waiting`))[0]?.waiting, { timeout: 10_000 }).toBe(true);
      const result = await continueFreshInTransaction(tx as unknown as Db, {
        companyId: failure.companyId, runId: failure.runId, trigger: "recovery_refused",
      });
      expect(result.kind).toBe("continued");
    });
    // The waiting pass must bind this exact message before any other gate opens.
    await expect.poll(async () => (await sql`select run_id from agent_wakeup_requests
      where id = ${failure.requestId}`)[0]?.run_id, { timeout: 5_000 }).toBeTruthy();
    await sql.begin(async tx => {
      await tx`update agents set status='idle', pause_reason=null, paused_at=null where status='paused'`;
      await tx`update companies set status='active' where status='paused'`;
      await tx`update issue_tree_holds set status='released'`;
      await tx`update issue_recovery_actions set status='cancelled', resolved_at=now() where status='active'`;
      await tx`insert into native_run_finalizations(company_id,issue_id,run_id,phase)
        select company_id,issue_id,id,'committed' from heartbeat_runs where runtime_mode='native' on conflict do nothing`;
      await tx`update heartbeat_runs set runner_profile_json=null where runner_profile_json ? 'nativeWorkspaceFinalizationOwner'`;
      await tx`update agent_wakeup_requests set status='cancelled' where payload ? 'earlier'`;
    });
    await notify(inputs.filter(i => i !== failure).map(hint));
    // One gate-cleared pass, before the worker could reconstruct that hint again.
    const received = async () => (await sql`select c.id from heartbeat_runs r join issue_comments c
      on c.company_id=r.company_id and c.issue_id=r.issue_id and r.context_snapshot->'wakeCommentIds' ? c.id::text
      where c.id=any(${inputs.map(i => i.commentId)}::uuid[]) and r.started_at is not null`).map(row => row.id).sort();
    await expect.poll(received, { timeout: 30_000 }).toEqual(inputs.map(i => i.commentId).sort());
    expect(held.releases).toBe(0);
  } finally {
    await Promise.all(children.map(kill));
    await sql.end();
    await temporary.cleanup();
    await rm(home, { recursive: true, force: true });
  }
}, 180_000);
