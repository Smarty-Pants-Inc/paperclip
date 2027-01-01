import { randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, authUsers, companies, createDb, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, expect, it } from "vitest";
import { heartbeatService } from "../services/heartbeat.js";
import { providerInputRedactor } from "../services/provider-input-redaction.js";
import { companyRegisteredSecretValues, createRunOutputSecretStore, createRunSecretRedactionRegistry, keepIssueRunRegistries,
  registeredSecretValuesForRuns } from "../services/run-secret-redaction.js";
import { secretService } from "../services/secrets.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// A start masks its text with the values registered for every run of the task. They stand inside each run's saved context,
// which can hold megabytes, and a start asks for them six times. A copy of them, kept by a trigger, lets the contexts stay
// closed. These cases hold what must not change with it: the same text, the same refusals, nothing ever taken as "no secrets".
describeEmbeddedPostgres("the secret registries of a long task's runs", () => {
  const ctx = useEmbeddedPostgres("run-registry-copies-");
  let meter: Db, home: string, oldHome: string | undefined;
  const workers: ReturnType<typeof heartbeatService>[] = [];

  beforeAll(async () => {
    meter = createDb(ctx.connectionString, { maxConnections: 1 });
    home = await mkdtemp(join(tmpdir(), "run-registry-copies-"));
    oldHome = process.env.PAPERCLIP_HOME;
    process.env.PAPERCLIP_HOME = home;
  });
  afterEach(async () => { for (const worker of workers.splice(0)) await worker.drainActiveRunExecutions(); });
  afterAll(async () => {
    await meter?.$client.end({ timeout: 1 });
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME;
    else process.env.PAPERCLIP_HOME = oldHome;
    // A start seals the instruction files it writes into the home.
    async function unseal(dir: string) {
      await chmod(dir, 0o700);
      for (const entry of await readdir(dir, { withFileTypes: true })) if (entry.isDirectory()) await unseal(join(dir, entry.name));
    }
    await unseal(home);
    await rm(home, { recursive: true, force: true });
  });

  const MASK = "***REDACTED***";
  const TOOL = "violet-sparrow-forest", TOOL_PART = "violet-sparrow", OUTPUT = "indigo-orchid \"quoted\"", KEY = "first-line-of-key\nsecond-line-of-key",
    ENVIRONMENT = "saffron-valley";

  /** Blocks of the saved contexts that `act` opened, whichever of the pool's connections it used. */
  async function opened(act: () => Promise<unknown>) {
    const blocks = async () => {
      // A session keeps its counts for a while. Take every session of the pool at once, and let each write its own down.
      const pool = ctx.db.$client;
      const sessions = await Promise.all(Array.from({ length: pool.options.max }, () => pool.reserve()));
      try { await Promise.all(sessions.map(session => session.unsafe("select pg_stat_force_next_flush()"))); }
      finally { for (const session of sessions) session.release(); }
      return Number((await meter.execute<{ blocks: string }>(sql`select toast_blks_hit + toast_blks_read as blocks
        from pg_statio_all_tables where relname = 'heartbeat_runs'`))[0]!.blocks);
    };
    const before = await blocks();
    await act();
    return await blocks() - before;
  }

  /** The runs as a release without the copies left them. (Without the table there is nothing to take away.) */
  async function asSavedBefore(runIds: readonly string[]) {
    const [table] = await ctx.db.execute<{ there: boolean }>(sql`select to_regclass('heartbeat_run_secret_registries') is not null as there`);
    if (table!.there) await ctx.db.execute(sql`delete from heartbeat_run_secret_registries where run_id = any(${sql.param([...runIds])}::uuid[])`);
  }
  const copied = async (runIds: readonly string[]) => (await ctx.db.execute<{ id: string }>(sql`select run_id as id from heartbeat_run_secret_registries
    where run_id = any(${sql.param([...runIds])}::uuid[]) order by run_id`)).map(row => row.id);
  /** The copies that differ from what their run's context holds now. */
  const outOfStep = async () => Number((await ctx.db.execute<{ n: string }>(sql`select count(*) as n from heartbeat_runs run
    join heartbeat_run_secret_registries kept on kept.run_id = run.id
    where kept.company_id <> run.company_id or kept.registries is distinct from (select coalesce(jsonb_object_agg(key, value), '{}'::jsonb)
      from jsonb_each(run.context_snapshot) where key in ('paperclipSecretRedactions', 'paperclipOutputSecretRedactions'))`))[0]!.n);

  /**
   * A task whose agent has worked `count` finished runs, each with `bytes` of saved context. Every run has an output registry
   * and every tenth a tool registry too. start() wakes the agent with a person's comment and goes up to the choice of the
   * runtime, after the last read of the registries before the provider.
   */
  async function longTask(count: number, bytes: number) {
    const db = ctx.db;
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Long task");
    const agentId = randomUUID(), issueId = randomUUID(), workspace = join(home, issueId);
    await mkdir(workspace);
    await db.insert(authUsers).values({ id: userId, name: "Reader", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    const secret = await secretService(db).create(companyId, { name: "fixture", key: "FIXTURE_VALUE", provider: "local_encrypted", value: ENVIRONMENT });
    const env = { FIXTURE_VALUE: { type: "secret_ref", secretId: secret.id, version: "latest" } };
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-6.1-sol", homeMode: "preconfigured", cwd: workspace, env } });
    await secretService(db).syncEnvBindingsForTarget(companyId, { targetType: "agent", targetId: agentId }, env);
    await db.insert(issues).values({ id: issueId, companyId, title: "Follow up", status: "todo", assigneeAgentId: agentId, responsibleUserId: userId });
    const [first] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "succeeded",
      finishedAt: new Date(), contextSnapshot: { issueId, taskId: issueId, paperclipIssue: { id: issueId } } }).returning();
    for (const value of [TOOL_PART, TOOL]) await createRunSecretRedactionRegistry(db).register(companyId, first!.id, value);
    await createRunOutputSecretStore(db).registerAll(companyId, first!.id, [OUTPUT, KEY]);
    // Text that does not compress away, as a saved history doesn't.
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, invocation_source, created_at, started_at, finished_at, context_snapshot)
      select run.company_id, run.agent_id, run.issue_id, run.native_issue_id, 'native', 'succeeded', 'automation', now() - make_interval(mins => n), now() - make_interval(mins => n), now() - make_interval(mins => n),
        (case when n % 10 = 0 then run.context_snapshot else run.context_snapshot - 'paperclipSecretRedactions' end) || jsonb_build_object('notes', pad.text)
      from heartbeat_runs run, generate_series(1, ${count - 1}::int) n, (select string_agg(md5(n::text), '') as text from generate_series(1, ${Math.ceil(bytes / 32)}::int) n) pad
      where run.id = ${first!.id}`);
    // The company's other tasks: the database then finds this task's runs by the task, as it does in a company that works.
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, invocation_source, created_at, context_snapshot)
      select ${companyId}::uuid, ${agentId}::uuid, 'succeeded', 'automation', now() - make_interval(mins => n),
        jsonb_build_object('issueId', md5((n % 200)::text), 'taskId', md5((n % 200)::text), 'paperclipIssue', jsonb_build_object('id', md5((n % 200)::text)))
      from generate_series(1, 6000) n`);
    await db.execute(sql`analyze heartbeat_runs`);
    const runs = (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.nativeIssueId, issueId))).map(run => run.id).sort();
    const all = await opened(() => db.execute(sql`select count(context_snapshot ->> 'none') from heartbeat_runs where native_issue_id = ${issueId}::uuid`));

    let reached: string | null = null;
    const worker = heartbeatService(db, { beforeNativeRuntimeSelection: async runId => {
      reached = runId;
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
      throw new Error("The provider is not part of this case");
    } });
    workers.push(worker);
    async function start(body: string) {
      const commentId = randomUUID();
      reached = null;
      await db.update(agents).set({ status: "idle" }).where(eq(agents.id, agentId));
      await db.insert(issueComments).values({ id: commentId, issueId, companyId, authorType: "user", authorUserId: userId, body });
      let runId = "";
      const blocks = await opened(async () => {
        const run = await worker.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user",
          requestedByActorId: userId, payload: { issueId, commentId }, contextSnapshot: { issueId, source: "issue.comment", wakeCommentId: commentId, wakeCommentIds: [commentId] } });
        runId = run!.id;
        await worker.drainActiveRunExecutions();
      });
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
      const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      return {
        reachedProvider: reached === runId, error: saved!.error,
        text: (saved!.contextSnapshot?.paperclipWakeComment as { body?: string } | undefined)?.body,
        /** How many of the finished runs' saved contexts it opened, by their blocks. */
        contexts: blocks / all * count,
      };
    }
    return { companyId, userId, agentId, issueId, runs, first: first!.id, all, start };
  }

  it("lets a start open none of 300 finished runs' saved contexts, and each once when they were saved before the copies", async () => {
    const task = await longTask(300, 250_000);
    expect(task.all, "the measure sees each of them").toBeGreaterThan(300 * 20);
    const body = `Use ${TOOL}, ${TOOL_PART}-meadow, ${OUTPUT}, ${JSON.stringify(OUTPUT)}, ${KEY} and ${ENVIRONMENT}. Not a violet.`;
    // The longest value wins, a value is found in its written-out form too, and one of this start's environment is masked with the rest.
    const masked = `Use ${MASK}, ${MASK}-meadow, ${MASK}, "${MASK}", ${MASK} and ${MASK}. Not a violet.`;
    const half = task.runs.filter((_, index) => index % 2 === 0);
    // A start opens its own run's context a few dozen times. That is some 20 contexts of a finished run, however many there are.
    const own = 30;
    const cases: [string, readonly string[], number][] = [
      ["every run has a copy", [], own],
      ["no run has one yet", task.runs, 300 * 1.1 + own],
      ["the next start", [], own],
      ["every second run has one", half, 150 * 1.1 + own],
      ["the start after that", [], own],
    ];
    for (const [name, before, most] of cases) {
      await asSavedBefore(before);
      const started = await task.start(body);
      process.stderr.write(`[300 finished runs] ${name}: opened as much as ${started.contexts.toFixed(1)} saved contexts\n`);
      expect(started.reachedProvider, `${name}: ${started.error}`).toBe(true);
      expect.soft(started.text, name).toBe(masked);
      expect.soft(started.contexts, name).toBeLessThan(most);
    }
    // The reads for the masking alone, without a run under way: not one block.
    const { companyId, issueId } = task;
    expect.soft(await opened(() => providerInputRedactor(ctx.db, { companyId, issueId }))).toBe(0);
    expect.soft(await opened(() => createRunSecretRedactionRegistry(ctx.db).redactionValuesForIssue(companyId, issueId))).toBe(0);
    expect(await copied(task.runs)).toEqual(task.runs);
    expect(await outOfStep()).toBe(0);
  }, 300_000);

  it("stops a start on an entry that can't be read, in a run with a copy and in one without", async () => {
    const task = await longTask(40, 250_000), [damaged] = task.runs.filter(id => id !== task.first);
    const [{ saved }] = await ctx.db.execute<{ saved: unknown }>(sql`select context_snapshot -> 'paperclipOutputSecretRedactions' as saved
      from heartbeat_runs where id = ${damaged!}`) as unknown as [{ saved: { fingerprintSha256: string; material: Record<string, unknown> }[] }];
    const forms: [unknown, string][] = [
      [null, "run_secret_registry_unreadable"],
      ["text", "run_secret_registry_unreadable"],
      [[...saved, { material: {} }], "run_secret_registry_unreadable"],
      // Its value was encrypted with a key that is gone.
      [[{ fingerprintSha256: "0".repeat(64), material: { ...saved[0]!.material, tag: Buffer.alloc(16).toString("base64") } }], "provider_input_unmaskable"],
    ];
    for (const [registry, code] of forms) {
      await ctx.db.execute(sql`update heartbeat_runs set context_snapshot = context_snapshot || jsonb_build_object('paperclipOutputSecretRedactions', ${JSON.stringify(registry)}::jsonb)
        where id = ${damaged!}`);
      for (const before of [[], task.runs]) {
        await asSavedBefore(before);
        const name = `${JSON.stringify(registry).slice(0, 30)}, ${before.length ? "without" : "with"} a copy`;
        const started = await task.start(`Use ${TOOL}.`);
        expect.soft(started.reachedProvider, name).toBe(false);
        expect.soft(started.error, name).toContain(code);
        // Its own run's context a few times, but not each of the 40 finished ones.
        if (!before.length) expect.soft(started.contexts, name).toBeLessThan(10);
      }
    }
    expect(await outOfStep()).toBe(0);
  }, 300_000);

  it("masks at the next step what this run and another run of the task register during a start", async () => {
    const db = ctx.db, task = await longTask(40, 250_000), other = task.runs.find(id => id !== task.first)!, late = "marigold-woodland";
    // Another run of the task registers its value at the moment this start's environment values are saved: after the start's
    // first reads, before its last. Its entry is made as every entry is, on a run of another task.
    const [elsewhere] = await db.insert(heartbeatRuns).values({ companyId: task.companyId, agentId: task.agentId, status: "succeeded", contextSnapshot: {} }).returning();
    await createRunSecretRedactionRegistry(db).registerToolValues(task.companyId, elsewhere!.id, [late]);
    await db.$client.unsafe(`create function register_meanwhile() returns trigger language plpgsql as $$ begin
        update heartbeat_runs run set context_snapshot = run.context_snapshot || jsonb_build_object('paperclipSecretRedactions',
          coalesce(run.context_snapshot -> 'paperclipSecretRedactions', '[]'::jsonb) || (made.context_snapshot -> 'paperclipSecretRedactions'))
        from heartbeat_runs made where run.id = '${other}' and made.id = '${elsewhere!.id}';
        return null; end $$;
      create trigger register_meanwhile after update of context_snapshot on heartbeat_runs for each row
        when (new.status = 'running' and jsonb_exists(new.context_snapshot, 'paperclipOutputSecretRedactions') and not jsonb_exists(old.context_snapshot, 'paperclipOutputSecretRedactions'))
        execute function register_meanwhile()`);
    try {
      const started = await task.start(`Use ${late} and ${ENVIRONMENT}.`);
      expect(started.reachedProvider, started.error ?? "").toBe(true);
      expect(started.text).toBe(`Use ${MASK} and ${MASK}.`);
      // Its own run's context a few dozen times, but not each of the 40 finished ones.
      expect.soft(started.contexts).toBeLessThan(40);
    } finally {
      await db.$client.unsafe("drop trigger register_meanwhile on heartbeat_runs; drop function register_meanwhile()");
    }
    // Step by step, for each way a value gets into a context.
    const [live] = await db.insert(heartbeatRuns).values({ companyId: task.companyId, agentId: task.agentId, issueId: task.issueId, status: "running",
      contextSnapshot: { issueId: task.issueId } }).returning();
    const scope = { companyId: task.companyId, issueId: task.issueId, runId: live!.id };
    const steps: [string, string, () => Promise<unknown>][] = [
      ["a tool value of this run", "amber-river-one", () => createRunSecretRedactionRegistry(db).register(task.companyId, live!.id, "amber-river-one")],
      ["this run's environment", "amber-river-two", () => createRunOutputSecretStore(db).registerAndResolveAll(task.companyId, live!.id, ["amber-river-two"])],
      ["another run's output", "amber-river-three", () => createRunOutputSecretStore(db).registerAll(task.companyId, other, ["amber-river-three"])],
      ["a run that joins the task", "marigold-woodland", () => db.execute(sql`update heartbeat_runs set native_issue_id = ${task.issueId}::uuid, scope_kind = 'issue', issue_id = ${task.issueId}::uuid where id = ${elsewhere!.id}`)],
    ];
    for (const [name, value, register] of steps) {
      await register();
      let text = "";
      const blocks = await opened(async () => { text = (await providerInputRedactor(db, scope))(`Use ${value}.`); });
      expect.soft(text, name).toBe(`Use ${MASK}.`);
      expect.soft(blocks, name).toBeLessThan(task.all / 40);
    }
    expect(await outOfStep()).toBe(0);
  }, 300_000);

  it("neither waits for a run that is being written nor stops its writer, and reads that run as it stands", async () => {
    const db = ctx.db, task = await longTask(120, 2_000), writer = createDb(ctx.connectionString, { maxConnections: 1 });
    const low = task.runs[0]!, high = task.runs.at(-1)!;
    const write = (tx: Pick<Db, "execute">, id: string) => tx.execute(sql`update heartbeat_runs set context_snapshot = context_snapshot || '{"note":"written"}'::jsonb where id = ${id}`);
    const others = task.runs.filter(id => id !== high);
    try {
      await asSavedBefore(task.runs);
      await writer.transaction(async tx => {
        await write(tx, high);
        const started = await task.start(`Use ${TOOL}, ${OUTPUT} and ${ENVIRONMENT}.`);
        expect(started.reachedProvider, started.error ?? "").toBe(true);
        expect(started.text).toBe(`Use ${MASK}, ${MASK} and ${MASK}.`);
        // It did not wait: the writer still holds its run, which is the only one left out.
        expect(await copied(task.runs)).toEqual(others);
      });
      expect(await copied(task.runs), "the writer brought its own run over").toEqual(task.runs);
      expect(await outOfStep()).toBe(0);

      // One transaction writes two runs of a batch, the later one first, with the batch in between.
      await asSavedBefore(task.runs);
      let filled = false, filling: Promise<unknown> = Promise.resolve();
      await writer.transaction(async tx => {
        await write(tx, high);
        filling = keepIssueRunRegistries(db, task.companyId, task.issueId).then(() => { filled = true; });
        for (;;) {
          const [waiting] = await meter.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity where wait_event_type = 'Lock' and datname = current_database()`);
          if (filled || waiting!.n > 0) break;
          await new Promise(resolve => setImmediate(resolve));
        }
        await write(tx, low);
      });
      await filling;
      expect(await copied(task.runs)).toEqual(task.runs);
      expect(await outOfStep()).toBe(0);
    } finally {
      await writer.$client.end({ timeout: 1 });
    }
  }, 300_000);

  it("goes on when a batch can't be copied, and reads its runs from their contexts, refusals included", async () => {
    const db = ctx.db, task = await longTask(120, 2_000), blocked = task.runs[60]!, only = "copper-lantern";
    await createRunOutputSecretStore(db).registerAll(task.companyId, blocked, [only]);
    await asSavedBefore(task.runs);
    // It refuses the batch's insert only, not the one of a writer of the run (that comes from inside a trigger).
    await db.$client.unsafe(`create function refuse_copy() returns trigger language plpgsql as $$ begin raise exception 'made-up fault'; end $$;
      create trigger refuse_copy before insert on heartbeat_run_secret_registries for each row
        when (new.run_id = '${blocked}' and pg_trigger_depth() = 0) execute function refuse_copy()`);
    try {
      const started = await task.start(`Use ${only}, ${TOOL} and ${ENVIRONMENT}.`);
      expect(started.reachedProvider, started.error ?? "").toBe(true);
      expect(started.text).toBe(`Use ${MASK}, ${MASK} and ${MASK}.`);
      // The batch of the 51st to the 100th run is missing, the two others are there.
      expect(await copied(task.runs)).toEqual([...task.runs.slice(0, 50), ...task.runs.slice(100)]);
      await db.execute(sql`update heartbeat_runs set context_snapshot = context_snapshot || '{"paperclipOutputSecretRedactions":null}'::jsonb where id = ${blocked}`);
      await asSavedBefore([blocked]);
      const refused = await task.start(`Use ${only}.`);
      expect(refused.reachedProvider).toBe(false);
      expect(refused.error).toContain("run_secret_registry_unreadable");
      expect(await copied([blocked])).toEqual([]);
    } finally {
      await db.$client.unsafe("drop trigger refuse_copy on heartbeat_run_secret_registries; drop function refuse_copy()");
    }
  }, 300_000);

  it("keeps the copy right for a writer that knows nothing of it, also with an empty search path", async () => {
    const db = ctx.db, task = await longTask(2, 2_000), session = createDb(ctx.connectionString, { maxConnections: 1 });
    const entries = async () => (await db.execute<{ n: Record<string, number> }>(sql`select (select coalesce(jsonb_object_agg(key, jsonb_array_length(value)), '{}'::jsonb)
      from jsonb_each(registries)) as n from heartbeat_run_secret_registries where run_id = ${task.first}`))[0]!.n;
    try {
      expect(await entries()).toEqual({ paperclipSecretRedactions: 2, paperclipOutputSecretRedactions: 2 });
      await session.$client.unsafe("set search_path = ''");
      await session.$client.unsafe(`update public.heartbeat_runs set context_snapshot = context_snapshot #- '{paperclipSecretRedactions,0}' where id = '${task.first}'`);
      expect(await entries()).toEqual({ paperclipSecretRedactions: 1, paperclipOutputSecretRedactions: 2 });
      await session.$client.unsafe(`update public.heartbeat_runs set context_snapshot = null where id = '${task.first}'`);
      expect(await entries()).toEqual({});
      expect(await copied([task.first])).toEqual([task.first]);
      // A write that leaves the context alone leaves the copy alone.
      const version = async () => (await db.execute<{ v: string }>(sql`select xmin::text || ctid::text as v from heartbeat_run_secret_registries where run_id = ${task.first}`))[0]!.v;
      const before = await version();
      await db.update(heartbeatRuns).set({ lastOutputSeq: 7, updatedAt: new Date() }).where(eq(heartbeatRuns.id, task.first));
      expect(await version()).toBe(before);
    } finally {
      await session.$client.end({ timeout: 1 });
    }
  }, 120_000);

  it("gives a company-wide and a task's read the same values with old and new runs mixed, and takes a run that names its task twice once", async () => {
    const db = ctx.db, { companyId } = await seedCompanyWithBoardAccess(db, "Mixed");
    const agentId = randomUUID(), issueId = randomUUID(), shared = "shared-by-two-runs", ids: string[] = [], tools: string[] = [], outputs: string[] = [];
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task" });
    // Every way a run names its task, the first of them twice over.
    const ways = [{ contextSnapshot: { issueId, paperclipIssue: { id: issueId } } }, { contextSnapshot: { paperclipIssue: { id: issueId } } },
      { contextSnapshot: { taskId: issueId } }, { issueId }, { nativeIssueId: issueId, runtimeMode: "native" }];
    for (let n = 0; n < 20; n++) {
      const way = ways[n % ways.length]!;
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded", ...way,
        contextSnapshot: { ...way.contextSnapshot, notes: "n".repeat(20_000) } }).returning();
      ids.push(run!.id);
      if (n % 3 === 0) {
        await createRunSecretRedactionRegistry(db).registerToolValues(companyId, run!.id, [`tool-value-${n}-of-a-run`, shared]);
        if (n % ways.length < 2) tools.push(`tool-value-${n}-of-a-run`);
      }
      await createRunOutputSecretStore(db).registerAll(companyId, run!.id, [`output-value-${n}-of-a-run`]);
      outputs.push(`output-value-${n}-of-a-run`);
    }
    const everything = [shared, ...outputs, ...Array.from({ length: 7 }, (_, n) => `tool-value-${n * 3}-of-a-run`)].sort();
    const mixed = ids.filter((_, index) => index % 2 === 0);
    for (const [name, before] of [["new runs", []], ["mixed", mixed], ["old runs", ids]] as const) {
      await asSavedBefore(before);
      expect.soft((await companyRegisteredSecretValues(db, companyId)).sort(), name).toEqual(everything);
      expect.soft([...(await registeredSecretValuesForRuns(db, companyId, ids)).values()].map(values => values.length), name)
        .toEqual(ids.map((_, n) => n % 3 === 0 ? 3 : 1));
      expect.soft((await createRunSecretRedactionRegistry(db).redactionValuesForIssue(companyId, issueId)).sort(), name).toEqual([shared, ...tools].sort());
      expect.soft((await providerInputRedactor(db, { companyId, issueId })).values.toSorted(), name).toEqual(everything);
    }
    await keepIssueRunRegistries(db, companyId, issueId);
    expect(await copied(ids), "every way a run names its task is brought over").toEqual(ids.toSorted());
  }, 120_000);

  it("reads no other company's entries, and loses a run's entries with the run", async () => {
    const db = ctx.db, value = "made-up-foreign-value", made: { companyId: string; agentId: string; runId: string }[] = [];
    const issueId = randomUUID();
    for (const name of ["One", "Other"]) {
      const { companyId } = await seedCompanyWithBoardAccess(db, name), agentId = randomUUID();
      await db.insert(agents).values({ id: agentId, companyId, name });
      if (!made.length) await db.insert(issues).values({ id: issueId, companyId, title: "Task" });
      // The other company's run names this company's task.
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded", contextSnapshot: { issueId, taskId: issueId, paperclipIssue: { id: issueId } } }).returning();
      await createRunSecretRedactionRegistry(db).registerToolValues(companyId, run!.id, [made.length ? value : "made-up-own-value"]);
      made.push({ companyId, agentId, runId: run!.id });
    }
    const [own, other] = made as [typeof made[0], typeof made[0]], both = [own.runId, other.runId];
    const companyOf = async () => (await db.execute<{ id: string; company: string }>(sql`select run_id as id, company_id as company
      from heartbeat_run_secret_registries where run_id = any(${sql.param(both)}::uuid[])`)).map(row => [row.id, row.company]);
    for (const before of [[], both]) {
      await asSavedBefore(before);
      await keepIssueRunRegistries(db, own.companyId, issueId);
      expect((await providerInputRedactor(db, { companyId: own.companyId, issueId }))(`Use ${value} and made-up-own-value.`)).toBe(`Use ${value} and ${MASK}.`);
      expect(await registeredSecretValuesForRuns(db, own.companyId, both)).toEqual(new Map([[own.runId, ["made-up-own-value"]], [other.runId, []]]));
      expect(await companyRegisteredSecretValues(db, own.companyId)).toEqual(["made-up-own-value"]);
      expect(await companyOf()).toEqual(expect.arrayContaining([[own.runId, own.companyId]]));
      if (before.length) expect(await copied(both), "a start brings over its own company's runs only").toEqual([own.runId]);
    }
    // The product keeps an agent or a company that has runs. Whoever removes them removes their runs first, and the entries go with these.
    await keepIssueRunRegistries(db, other.companyId, issueId);
    await expect(db.delete(agents).where(eq(agents.id, other.agentId))).rejects.toThrow();
    expect(await copied(both)).toEqual(both.toSorted());
    await db.delete(heartbeatRuns).where(eq(heartbeatRuns.agentId, other.agentId));
    expect(await copied(both)).toEqual([own.runId]);
    await db.delete(heartbeatRuns).where(eq(heartbeatRuns.companyId, own.companyId));
    expect(await copied(both)).toEqual([]);
    await db.delete(agents).where(eq(agents.id, other.agentId));
    expect(await db.select({ id: companies.id }).from(companies).where(eq(companies.id, other.companyId))).toHaveLength(1);
  }, 120_000);
});
