import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { cardsOf, ended, nativeAgent, nativeBinaries, processAgent, runsOf, startServer, terminal, until, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";

// The edges of the write that gives a run its task's project when its first preparation starts, on the real server.
//
// No module of the server is patched by these tests. Its Codex command is the repository's own fixture, through the
// repository's loader (tests/e2e/fixtures/composer-stop-codex-loader.mjs). To see and reach an exact moment, the test adds
// triggers to the server's own disposable database: one keeps every version of each stored run, one moves a task when a
// named write lands, and one makes a task's checkout wait for a lock that the test holds.

const CHECKOUT_LOCK = 4_220_114;
const nativeIt: typeof it.skip = nativeBinaries ? it : it.skip;

async function watch(server: Server) {
  await server.db.$client.unsafe(`
    create schema moved_task_test;
    create table moved_task_test.versions (seq bigserial primary key, run_id uuid, stored jsonb, lease_live boolean);
    create table moved_task_test.moves (issue_id uuid, at_write text, project_id uuid, done_at timestamptz);
    create table moved_task_test.held_agents (agent_id uuid);
    create table moved_task_test.stopped_tasks (issue_id uuid);
    create function moved_task_test.keep_version() returns trigger language plpgsql as $$
    declare landed text; target uuid; live boolean := coalesce(new.controller_lease_expires_at > clock_timestamp(), false);
    begin
      insert into moved_task_test.versions (run_id, stored, lease_live) values (new.id, to_jsonb(new), live);
      if tg_op = 'UPDATE' then
        if new.context_snapshot -> 'projectId' is distinct from old.context_snapshot -> 'projectId' then landed := 'project';
        elsif jsonb_exists(new.context_snapshot, 'skillVersions') and not jsonb_exists(old.context_snapshot, 'skillVersions') then landed := 'configuration'; end if;
        update moved_task_test.moves m set done_at = clock_timestamp()
          where m.issue_id::text = new.context_snapshot ->> 'issueId' and m.at_write = landed and m.done_at is null returning m.project_id into target;
        if found then update issues set project_id = target where id::text = new.context_snapshot ->> 'issueId'; end if;
        perform pg_notify('moved_task_runs', json_build_object('run', new.id, 'project', new.context_snapshot ->> 'projectId', 'leaseLive', live)::text);
      end if;
      return null;
    end $$;
    create trigger moved_task_versions after insert or update on heartbeat_runs for each row execute function moved_task_test.keep_version();
    create function moved_task_test.hold_checkout() returns trigger language plpgsql as $$
    declare target uuid;
    begin
      if new.checkout_run_id is not null and new.checkout_run_id is distinct from old.checkout_run_id
        and exists (select 1 from moved_task_test.held_agents where agent_id = new.assignee_agent_id) then
        perform pg_advisory_xact_lock(${CHECKOUT_LOCK});
        update moved_task_test.moves m set done_at = clock_timestamp() where m.issue_id = new.id and m.at_write = 'checkout' and m.done_at is null returning m.project_id into target;
        if found then
          new.project_id := target;
          perform pg_notify('moved_task_runs', json_build_object('run', new.checkout_run_id, 'checkedOutIn', target)::text);
        end if;
      end if;
      if new.checkout_run_id is not null and exists (select 1 from moved_task_test.stopped_tasks where issue_id = new.id) then
        update heartbeat_runs set result_json = coalesce(result_json, '{}'::jsonb) || '{"executionCancellation":{"state":"requested"}}'::jsonb where id = new.checkout_run_id;
      end if;
      return new;
    end $$;
    create trigger moved_task_checkout before update on issues for each row execute function moved_task_test.hold_checkout();`);
}

/** A company with an old and a new project. Each has its own checkout, and guidance that the other project blocks. */
async function guidedCompany(server: Server, label: string, kind: "process" | "native" = "process") {
  const { api, work } = server, sql = server.db.$client;
  const tag = randomUUID().slice(0, 8);
  const { id: companyId } = await api<Json>("create company", "POST", "/companies", { name: `Moved task ${label}` });
  const project = async (name: "old" | "new") => {
    const directory = path.join(work, `${name}-checkout-${tag}`), branch = `${name}-branch-${tag}`, repository = `https://example.test/${name}-repository-${tag}.git`;
    mkdirSync(directory);
    const git = (...args: string[]) => execFileSync("git", ["-C", directory, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", ...args], { stdio: "ignore" });
    git("init", "-q", "-b", branch); git("commit", "-q", "--allow-empty", "-m", "Fixture"); git("remote", "add", "origin", repository);
    const id = (await api<Json>("create project", "POST", `/companies/${companyId}/projects`, { name: `${name} project` })).id as string;
    const workspace = await api<Json>("add checkout", "POST", `/projects/${id}/workspaces`, { name: `${name} checkout`, cwd: directory, repoUrl: repository, repoRef: branch, isPrimary: true });
    return { id, workspaceId: workspace.id as string, directory, branch, repository };
  };
  const before = await project("old"), after = await project("new");
  const busy = path.join(server.agentDir, `busy-${tag}`);
  const agent = kind === "native" ? await nativeAgent(server, companyId, `${label} agent`)
    : await processAgent(server, companyId, `${label} agent`, `while [ -e '${busy}' ]; do sleep 0.1; done`);
  // A made-up app: its one tool is listed by hand, because there is no provider to list it. The rest goes through the routes.
  for (const [name, blockedIn] of [["OLD", after.id], ["NEW", before.id]] as const) {
    const tool = `read_${name.toLowerCase()}`;
    const [app] = await sql`insert into tool_applications (company_id, application_key, name, type, status) values (${companyId}, ${`${tool}-${tag}`}, ${`Guidance ${name}`}, 'mcp_http', 'active') returning id`;
    const [connection] = await sql`insert into tool_connections (company_id, application_id, name, uid, transport, status, enabled, health_status, credential_policy, config)
      values (${companyId}, ${app!.id}, ${`${name} only`}, ${`test/${randomUUID()}`}, 'mcp_remote', 'active', true, 'ok', 'shared', ${JSON.stringify({ url: "https://8.8.8.8/mcp" })}::text::jsonb) returning id`;
    await sql`insert into connection_grants (company_id, connection_id, kind, status, is_default) values (${companyId}, ${connection!.id}, 'organization', 'active', true)`;
    const [entry] = await sql`insert into tool_catalog_entries (company_id, application_id, connection_id, entry_kind, name, tool_name, title, risk_level, is_read_only, status, version_hash, schema_hash)
      values (${companyId}, ${app!.id}, ${connection!.id}, 'tool', ${tool}, ${tool}, ${`Read ${name}`}, 'read', true, 'active', ${randomUUID()}, ${randomUUID()}) returning id`;
    await api("add guidance", "PATCH", `/tool-connections/${connection!.id}`, { agentInstructions: { enabled: true, text: `GUIDANCE-${name}: use this connection here.` } });
    await api("give it to the agent", "POST", `/companies/${companyId}/tools/apps/${connection!.id}/finish`, { enabledCatalogEntryIds: [entry!.id], askFirstCatalogEntryIds: [], access: { agentIds: [agent] } });
    await api("block it elsewhere", "POST", `/companies/${companyId}/tools/policies`, { name: `${name} blocked elsewhere`, policyType: "block", priority: 0, selectors: { connectionId: connection!.id, projectIds: [blockedIn] } });
  }
  const runs = (issueId: string) => runsOf(server, companyId, issueId);
  const task = async (title: string) => (await api<Json>("create task", "POST", `/companies/${companyId}/issues`, { title, description: "Read the made-up March report.",
    projectId: before.id, assigneeAgentId: agent, status: "todo" })).id as string;
  const move = (issueId: string, projectId: string | null) => api("move task", "PATCH", `/issues/${issueId}`, { projectId });
  const working = (issueId: string) => until("the task's run to work", async () => (await runs(issueId)).find(run => run.status === "running" && run.handedOff));
  const hold = () => writeFileSync(busy, ""), release = () => rmSync(busy, { force: true });
  /** A run that waits in the queue behind the agent's working run. */
  const queued = async (title: string) => {
    hold();
    await working(await task(`${title}: the run before it`));
    const issueId = await task(title);
    return { issueId, runId: (await until("the task's run to queue", async () => (await runs(issueId)).find(run => run.status === "queued"))).id };
  };
  /** Every run of the task has ended, and the server made no other one after it: it follows a run without a comment by one more. */
  const quiet = (issueId: string) => {
    let last = "", since = Date.now();
    return until("the task to be quiet", async () => {
      const seen = await runs(issueId), now = seen.map(run => `${run.id} ${run.status}`).join();
      if (now !== last) { last = now; since = Date.now(); }
      return seen.length > 1 && seen.every(run => terminal.includes(run.status)) && Date.now() - since > 3_000;
    });
  };
  const wake = async (issueId: string) => {
    const known = new Set((await runs(issueId)).map(run => run.id));
    await api("wake the agent", "POST", `/agents/${agent}/wakeup`, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId } });
    return (await until("the wake's run", async () => (await runs(issueId)).find(run => !known.has(run.id)))).id;
  };
  const versions = async (runId: string): Promise<Json[]> => (await sql`select stored from moved_task_test.versions where run_id = ${runId} order by seq`).map(row => row.stored as Json);
  const executionWorkspace = async (issueId: string) => (await sql`select execution_workspace_id from issues where id = ${issueId}`)[0]!.execution_workspace_id as string | null;
  const old = (workspaceId: string | null) => ({ project: before.id, "project workspace": before.workspaceId, path: before.directory, repository: before.repository,
    branch: before.branch, guidance: "GUIDANCE-OLD", ...(workspaceId ? { "execution workspace": workspaceId } : {}) });
  return { companyId, agent, before, after, runs, task, move, working, hold, release, queued, quiet, wake, versions, executionWorkspace, old,
    end: (issueId: string, runId: string) => ended(server, companyId, issueId, runId), cards: (issueId: string) => cardsOf(server, companyId, issueId) };
}

const context = (stored: Json) => (stored.context_snapshot ?? {}) as Json;
const projectOf = (stored: Json) => (context(stored).projectId ?? null) as string | null;
const guidanceOf = (stored: Json) => String(context(stored).connectionInstructions?.text ?? "");
/** Where the whole stored run holds one of these values. */
function placesOf(stored: Json, values: Record<string, string>) {
  const found = new Set<string>();
  const walk = (value: unknown, at: string): void => {
    if (typeof value === "string") { for (const [name, text] of Object.entries(values)) if (value.includes(text)) found.add(`${at}: ${name}`); }
    else if (value && typeof value === "object") for (const [key, inner] of Object.entries(value)) walk(inner, at ? `${at}.${key}` : key);
  };
  walk(stored, "");
  return [...found].sort();
}

describe("a moved task's run that was never prepared: the edges, on the real server", () => {
  let server: Server;
  const runsOn = (env: Record<string, string>) => {
    beforeAll(async () => { server = await startServer(env); await watch(server); }, 600_000);
    afterAll(async () => { await server?.stop(); }, 120_000);
  };

  /** The next run after one that worked in the old project, compared with the run made when the same task is moved idle. */
  async function expectNothingOld(c: Awaited<ReturnType<typeof guidedCompany>>, issueId: string, nextId: string, old: Record<string, string>, target: string | null) {
    const all = await c.versions(nextId);
    expect(placesOf(all[0]!, old).length, "the next run was made with the old project's values").toBeGreaterThan(5);
    const written = all.findIndex(stored => projectOf(stored) === target);
    expect(written, "the start wrote the task's project").toBeGreaterThan(0);
    const next = await c.end(issueId, nextId);
    expect({ status: next.status, errorCode: next.errorCode, stored: next.stored }).toEqual({ status: "succeeded", errorCode: null, stored: target });
    await c.quiet(issueId);
    await c.move(issueId, c.before.id);
    await c.move(issueId, target);
    const idle = (await c.versions(await c.wake(issueId)))[0]!;
    process.stdout.write(`OBS ${JSON.stringify({ made: placesOf(all[0]!, old).length, written: placesOf(all[written]!, old), idle: placesOf(idle, old) })}\n`);
    expect(placesOf(all[written]!, old)).toEqual(placesOf(idle, old));
    return all;
  }

  describe("process runs", () => {
    runsOn(WITHOUT_PERIODIC_RECOVERY);

    it.each(["the new project", "no project"] as const)("D: the next run after a working run whose task moved to %s keeps nothing of the old project", async where => {
      const c = await guidedCompany(server, "D"), target = where === "no project" ? null : c.after.id;
      c.hold();
      const issueId = await c.task("Moved while its run works");
      const first = await c.working(issueId);
      const old = c.old(await c.executionWorkspace(issueId));
      await c.move(issueId, target);
      c.release();
      const next = await until("the next run", async () => (await c.runs(issueId)).find(run => run.retryOf === first.id));
      await c.end(issueId, next.id);
      const all = await expectNothingOld(c, issueId, next.id, old, target);
      // With no project, neither project's block applies, so a run may have both.
      if (target) { expect(guidanceOf(all.at(-1)!)).toContain("GUIDANCE-NEW"); expect(guidanceOf(all.at(-1)!)).not.toContain("GUIDANCE-OLD"); }
      expect(projectOf((await c.versions(first.id)).at(-1)!), "the run that worked keeps its project").toBe(c.before.id);
    }, 300_000);

    /** The task moves while its run waits, and an attempted-run cap does not agree with the move. */
    it.each(["the new project's cap has not counted it", "the old project's cap has counted it"] as const)("leaves a queued run as it was when %s", async which => {
      const c = await guidedCompany(server, "Cap"), capped = which.startsWith("the new") ? c.after.id : c.before.id;
      await server.api("cap the project", "POST", `/companies/${c.companyId}/budgets/policies`, { scopeType: "project", scopeId: capped, metric: "attempted_runs",
        windowKind: "rolling_24h", amount: 5, hardStopEnabled: true });
      const { issueId, runId } = await c.queued("Moved under a cap");
      await c.move(issueId, c.after.id);
      c.release();
      const run = await c.end(issueId, runId);
      // A setup that fails before dispatch records its own row of the kind pre_lease_failed. Every other row is the claim's.
      const attempts = await server.db.$client`select project_id, outcome, trigger_kind from budget_run_attempts where company_id = ${c.companyId} and heartbeat_run_id = ${runId}`;
      const claimed = attempts.filter(row => row.trigger_kind !== "pre_lease_failed");
      process.stdout.write(`OBS ${JSON.stringify({ which, attempts: attempts.map(row => [row.project_id === c.after.id ? "new" : "old", row.trigger_kind, row.outcome]), status: run.status, errorCode: run.errorCode, handedOff: run.handedOff })}\n`);
      expect(claimed.map(row => row.project_id), "where the claim counted the run").toEqual(which.startsWith("the new") ? [] : [c.before.id]);
      expect([...new Set((await c.versions(runId)).map(projectOf))], "projects of the stored run").toEqual([c.before.id]);
      // As before the change: its setup is refused, so it does not work in the new project without being counted there.
      expect({ status: run.status, errorCode: run.errorCode, handedOff: run.handedOff }).toEqual({ status: "failed", errorCode: "setup_failed", handedOff: false });
    }, 300_000);

    it.each(["executionPolicy", "workspaceValidationRecovery", "retryWorkspaceRefusal"] as const)("keeps %s, which the run before it stored, and leaves the next run as it was", async key => {
      const c = await guidedCompany(server, "Limit");
      c.hold();
      const issueId = await c.task("Moved while its limited run works");
      const first = await c.working(issueId);
      const workspaceId = (await c.executionWorkspace(issueId))!;
      // In the shape that a preparation or a retry stores (run-trust-preset.ts, retries.ts, workspace-preparation.ts).
      const limit = { executionPolicy: { trustPreset: "low_trust_review", authorizationPolicy: { trustPreset: "low_trust_review", trustBoundary: { mode: "low_trust_review", companyId: c.companyId, projectIds: [c.before.id] } } },
        workspaceValidationRecovery: { strategy: "quarantine_failed_workspace_and_retry_clean", sourceRunId: first.id, failedExecutionWorkspaceId: workspaceId },
        retryWorkspaceRefusal: { intentId: randomUUID(), workspaceId, leaseId: null } }[key];
      await server.db.$client`update heartbeat_runs set context_snapshot = context_snapshot || ${JSON.stringify({ [key]: limit })}::text::jsonb where id = ${first.id}`;
      await c.move(issueId, c.after.id);
      c.release();
      const next = await until("the next run", async () => (await c.runs(issueId)).find(run => run.retryOf === first.id));
      await c.end(issueId, next.id);
      const all = await c.versions(next.id);
      expect(all.length).toBeGreaterThan(1);
      for (const stored of all) {
        expect(context(stored)[key]).toEqual(limit);
        expect(projectOf(stored)).toBe(c.before.id);
      }
    }, 300_000);

    it("S: a Stop that lands while the run starts leaves the run in its old project", async () => {
      const c = await guidedCompany(server, "Stop");
      const { issueId, runId } = await c.queued("Stopped while it starts");
      await c.move(issueId, c.after.id);
      // The first thing that a Stop writes on a running run (run-control.ts), as the start checks its task out. The Stop
      // route itself also needs the task's row, so it cannot land inside the checkout.
      await server.db.$client`insert into moved_task_test.stopped_tasks values (${issueId})`;
      c.release();
      await c.end(issueId, runId);
      const all = await c.versions(runId);
      expect(all.some(stored => stored.result_json?.executionCancellation?.state === "requested"), "the Stop landed").toBe(true);
      expect(all.filter(stored => projectOf(stored) !== c.before.id)).toEqual([]);
    }, 300_000);

    it("W: a task that goes back while its run prepares, and returns before the final check, never gives the run the old project's guidance", async () => {
      const c = await guidedCompany(server, "Back and forth"), sql = server.db.$client;
      // The task's first run leaves its prepared setup, made in the old project, for the task's next run.
      const issueId = await c.task("Goes back and returns");
      const first = await until("the first run", async () => (await c.runs(issueId))[0]);
      await c.end(issueId, first.id);
      expect(guidanceOf((await c.versions(first.id)).at(-1)!)).toContain("GUIDANCE-OLD");
      await c.quiet(issueId);
      c.hold();
      await c.working(await c.task("The run before it"));
      const runId = await c.wake(issueId);
      await c.move(issueId, c.after.id);
      await sql`insert into moved_task_test.moves (issue_id, at_write, project_id) values (${issueId}, 'project', ${c.before.id}), (${issueId}, 'configuration', ${c.after.id})`;
      c.release();
      const run = await c.end(issueId, runId);
      const moves = (await sql`select at_write, done_at is not null as done from moved_task_test.moves where issue_id = ${issueId} order by at_write desc`).map(row => ({ ...row }));
      const all = await c.versions(runId);
      process.stdout.write(`OBS ${JSON.stringify({ status: run.status, errorCode: run.errorCode, handedOff: run.handedOff, moves, old: all.filter(stored => projectOf(stored) === c.after.id && guidanceOf(stored).includes("GUIDANCE-OLD")).length })}\n`);
      expect(moves, "the task went back once the run had the new project, and returned when its configuration was ready")
        .toEqual([{ at_write: "project", done: true }, { at_write: "configuration", done: true }]);
      expect(all.filter(stored => projectOf(stored) === c.after.id).length).toBeGreaterThan(0);
      expect(all.filter(stored => projectOf(stored) === c.after.id && guidanceOf(stored).includes("GUIDANCE-OLD"))).toEqual([]);
      // Its guidance was read while the task was back in the old project, so its setup is refused. It does not reach its agent.
      expect({ status: run.status, errorCode: run.errorCode, handedOff: run.handedOff }).toEqual({ status: "failed", errorCode: "setup_failed", handedOff: false });
    }, 300_000);
  });

  describe.skipIf(!nativeBinaries)("native runs", () => {
    runsOn({});

    it("D, native: the server's own retry of a run that passed its first turn keeps nothing of the old project", async () => {
      const c = await guidedCompany(server, "D native", "native");
      const logged = server.providerLog().length;
      writeFileSync(path.join(server.providerDir, "CAPACITY"), "");
      const issueId = await c.task("Moved in its first turn");
      await until("the first turn to be open", async () => server.providerLog().slice(logged).includes("holds its turn"), 240_000);
      const first = await until("the run's own first-turn receipt", async () => (await c.runs(issueId)).find(run => run.runtimeMode === "native" && run.handedOff && run.firstTurnRun === run.id));
      const old = c.old(await c.executionWorkspace(issueId));
      await c.move(issueId, c.after.id);
      writeFileSync(path.join(server.providerDir, "RELEASE"), "");
      const next = await until("the run's retry", async () => (await c.runs(issueId)).find(run => run.retryOf === first.id));
      await ended(server, c.companyId, issueId, next.id, 300_000);
      expect(next.firstTurnRun, "the first-turn receipt stays with the run before the retry").not.toBe(first.id);
      await expectNothingOld(c, issueId, next.id, old, c.after.id);
    }, 900_000);
  });
});

describe("a moved task's run that its server hands over while it starts, on the real server", () => {
  let server: Server | undefined;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    // A separate controller takes over only with cross-process work, which needs the database's own address before the start.
    database = await startEmbeddedPostgresTestDatabase("moved-task-handover-");
    server = await startServer({ PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_TEST_POSTGRES_ADMIN_URL: database.connectionString,
      PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(database.connectionString).host });
    await watch(server);
  }, 600_000);
  afterAll(async () => { await server?.stop(); await database?.cleanup(); }, 120_000);

  nativeIt("H: a start that gave its run to the next server writes no project on it", async () => {
    const on = server!, sql = on.db.$client;
    const c = await guidedCompany(on, "Handover", "native");
    const seen: Array<{ run: string; project?: string | null; leaseLive?: boolean; checkedOutIn?: string }> = [];
    await sql.listen("moved_task_runs", payload => { seen.push(JSON.parse(payload)); });
    await sql`insert into moved_task_test.held_agents values (${c.agent})`;
    let runId = "";
    await sql.begin(async tx => {
      await tx`select pg_advisory_xact_lock(${CHECKOUT_LOCK})`;
      const issueId = await c.task("Handed over while it starts");
      runId = (await until("the run's start to reach its checkout", async () =>
        (await sql`select 1 from pg_locks where locktype = 'advisory' and not granted and objid = ${CHECKOUT_LOCK}`).length > 0
          ? (await c.runs(issueId)).find(run => run.status === "running") : null)).id;
      // The start waits with the task's row in hand. The task it reads from its checkout is in the new project.
      await sql`insert into moved_task_test.moves (issue_id, at_write, project_id) values (${issueId}, 'checkout', ${c.after.id})`;
      expect(seen.filter(event => event.run === runId && "leaseLive" in event).at(-1), "the start holds its lease").toMatchObject({ leaseLive: true });
      // A run has no live lease before its start takes one either. Only what comes after this is the handover.
      const held = seen.length;
      on.signal("SIGTERM");
      await until("the shutdown to hand the run over", async () => seen.slice(held).some(event => event.run === runId && event.leaseLive === false), 60_000, 20);
    });
    expect(await on.exitedWithin(90_000), "the server joined the start and exited").toBe(true);
    const own = seen.filter(event => event.run === runId), handover = own.findIndex((event, index) => event.leaseLive === false && own[index - 1]?.leaseLive === true);
    process.stdout.write(`OBS ${JSON.stringify({ events: own.map(event => event.checkedOutIn ? "checked out in " + (event.checkedOutIn === c.after.id ? "new" : "old") : (event.project === c.before.id ? "old" : "new") + (event.leaseLive ? " live" : " expired")) })}\n`);
    // The start went on after the handover and read its task in the new project. It wrote no project on the run.
    expect(own.findIndex(event => event.checkedOutIn === c.after.id)).toBeGreaterThan(handover);
    expect(own.filter(event => "project" in event && event.project !== c.before.id)).toEqual([]);
  }, 600_000);
});
