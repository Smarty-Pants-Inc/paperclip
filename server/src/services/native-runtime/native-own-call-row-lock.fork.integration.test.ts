import { channel } from "node:diagnostics_channel";
import { createServer, request as httpRequest } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { createDb, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, remotePreparedWorkspace, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { startSecondController } from "../../__tests__/helpers/second-controller.fork.js";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { invokeRunCallHandler, withLiveRunCallAdmission } from "../../http/live-run-call-admission.js";
import { holdOwnControllerInstanceForClaim } from "../controller-instance-lease.js";
import { bindNativeExecutionLease, setNativeExecutionActive } from "./native-active-runs.js";
import { renewNativeExecutionLeasesNow, renewNativeSessionExecutionLease, startNativeSessionExecutionLeaseRenewal } from "./native-execution-lease.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { registerNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";

// Fork: a live run's own server call and the row that holds the run's execution lease. A statement that only reads must
// leave the row free, or a slow one costs the run its lease; every other statement holds it until its commit, so that
// nothing is written for a run that was taken over. The calls go through the listener's real admission and fence, the
// lease through its real renewal, and a second controller in a process of its own takes the run over. A statement is "open" while it waits for a table that the test has locked.
describeEmbeddedPostgres("a running run's own call and the row of its lease", () => {
  const fixture = nativeRestartFixture();
  beforeEach(() => { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true"); vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "test-only"); });
  const closing: Array<() => Promise<unknown>> = [];
  afterEach(async () => {
    for (const close of closing.splice(0).reverse()) await close();
    vi.unstubAllEnvs();
  });
  let runs = 0;

  const secondController = () => {
    const controller = startSecondController(fixture.current.temporary.connectionString);
    closing.push(controller.stop);
    return controller;
  };

  async function liveRun() {
    const run = await fixture.seedRun(`OWN${++runs}`);
    const { companyId, agentId, runtimeRoot, temporary } = fixture.current;
    const { db, runId, issueId } = run;
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...run.preparedProfile, nativeWorkspaceSync: remotePreparedWorkspace() } })
      .where(eq(heartbeatRuns.id, runId));
    const controller = await currentNativeControllerIdentity();
    await db.transaction(tx => holdOwnControllerInstanceForClaim(tx));
    const [claim] = await claimNativeRestartRecoveries({ db, controller, runIds: [runId], restartKind: "hard" });
    if (claim?.kind !== "bootstrap_incomplete") throw new Error(`Unexpected initial claim: ${claim?.kind}`);
    const lease = { db, companyId, issueId, runId, controller, leaseOwner: claim.leaseOwner, attempt: claim.providerAttempt };
    const options = fixture.transportOptions(run, join(runtimeRoot, runId));
    const authority = new DurablePrpControlPlane({ stateDirectory: options.stateDirectory, identity: options.prpIdentity,
      expectedRunnerVersion: "fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    try {
      await registerNativeRunnerCheckpoint({ db, binding: { companyId, issueId, runId }, bootId: controller.bootId, authority });
    } finally { await authority.stop(); }
    await renewNativeSessionExecutionLease({ ...lease, leaseTtlMs: 60_000 });
    setNativeExecutionActive(runId, true);
    bindNativeExecutionLease({ companyId, runId, leaseOwner: claim.leaseOwner, controllerGeneration: claim.controllerGeneration });
    closing.push(async () => setNativeExecutionActive(runId, false, companyId));

    // The other side: a second client, so that nothing it does is part of the call.
    const outside = createDb(temporary.connectionString);
    await outside.execute(sql.raw(`
      drop table if exists own_call_gate, own_call_notes, own_call_copy; drop sequence if exists own_call_seq;
      create table own_call_gate as select 7 as n; create table own_call_notes (note text); create sequence own_call_seq;
      create or replace function own_call_note(note text) returns bigint language plpgsql as
        $$ declare n bigint; begin insert into own_call_notes values (note); n := nextval('own_call_seq'); return n; end $$`));

    const works = new Map<string, () => Promise<unknown>>();
    const server = createServer();
    server.on("request", withLiveRunCallAdmission(server, (request, response) => {
      void Promise.resolve(invokeRunCallHandler(request, works.get(request.url!)!))
        .then(() => response.writeHead(200).end("done"), (error: Error) => {
          let cause = error; while (cause.cause instanceof Error) cause = cause.cause;
          response.writeHead(500).end(cause.message);
        });
    }));
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    closing.push(async () => { server.closeAllConnections(); await new Promise(resolve => server.close(resolve)); });
    const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId);
    /** One server call of the run; resolves with what it was answered. */
    const call = (work: () => Promise<unknown>) => new Promise<string>((resolve, reject) => {
      const path = `/${works.size}`;
      works.set(path, async () => { await work(); });
      httpRequest({ port: (server.address() as AddressInfo).port, host: "127.0.0.1", path, headers: { authorization: `Bearer ${token}` } },
        response => { let body = ""; response.setEncoding("utf8").on("data", part => { body += part; }).on("end", () => resolve(body)); })
        .on("error", reject).end();
    });
    /** Runs `during` while the call's statement on `own_call_gate` is open. */
    const whileOpen = async <T,>(work: () => Promise<unknown>, during: () => Promise<T>) => {
      let open!: () => void, gate: Promise<unknown> = Promise.resolve();
      const opened = new Promise<void>(resolve => { open = resolve; });
      try {
        await new Promise<void>((locked, failed) => {
          gate = outside.transaction(async tx => {
            await tx.execute(sql`lock table own_call_gate in access exclusive mode`);
            locked();
            await opened;
          }).catch(failed);
        });
        const answer = call(work);
        await waitForCondition("the call's statement to be open", async () => (await outside.execute(sql`
          select 1 from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and relation = 'own_call_gate'::regclass and not granted`)).length > 0);
        const result = await during();
        open();
        return { result, answer: await answer };
      } finally { open(); await gate; }
    };
    /** Whether another session gets the row, with the lock an ordinary update takes or with that of a takeover. */
    const rowIs = (strength: "no key update" | "update") => outside.transaction(async tx => {
      await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, runId)).for(strength, { noWait: true });
      return "free";
    }).catch((error: { cause?: { code?: string } }) => { if (error.cause?.code !== "55P03") throw error; return "held"; });
    const row = async () => (await outside.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
    const endLease = () => outside.transaction(async tx => {
      await tx.execute(sql`set local lock_timeout = '5s'`);
      await tx.update(nativeRunFinalizations).set({ leaseExpiresAt: sql`clock_timestamp()` }).where(eq(nativeRunFinalizations.runId, runId));
    });
    const count = async (table: string) => Number((await outside.execute(sql.raw(`select count(*) as n from ${table}`)))[0]!.n);
    return { ...lease, outside, call, whileOpen, rowIs, row, endLease, count };
  }
  type Run = Awaited<ReturnType<typeof liveRun>>;
  const text = (statement: string) => (run: Run) => run.db.execute(sql.raw(statement));

  it("leaves the row free while a statement that only reads is open", async () => {
    const run = await liveRun();
    const reads: Record<string, (run: Run) => Promise<unknown>> = {
      "a select": text("select n from own_call_gate"),
      "a select with values": ({ db }) => db.execute(sql`select n, ${"delete; insert"}::text from own_call_gate where n = ${7}`),
      "brackets first": text("(select n from own_call_gate) union all (select 1)"),
      "a with inside": text("select n from (with g as materialized (select n from own_call_gate) select n from g) s"),
      "a with first": text(`
        WITH comment_masks AS MATERIALIZED (SELECT n FROM own_call_gate), hits AS (SELECT count(*) AS n FROM comment_masks)
        SELECT n FROM hits`),
      "words like those of a write": text("select n as updated_at, 'x' as deleted from own_call_gate -- inserted"),
      "prose in a line comment": text(`select n from own_call_gate
        -- It's only a marker; an update of the text keeps it.
        where n > 0 -- the person's; "always`),
      "a comment mark inside a string and a name": text(`select n as "a -- name", 'it''s -- not one' from own_call_gate -- prose; more`),
      "a check of a text": text("select pg_catalog.pg_input_is_valid(n::text, 'uuid') from own_call_gate"),
    };
    const found: Record<string, unknown> = {};
    for (const [name, work] of Object.entries(reads)) found[name] = await run.whileOpen(() => work(run), () => run.rowIs("update"));
    expect(found).toEqual(Object.fromEntries(Object.keys(reads).map(name => [name, { result: "free", answer: "done" }])));
  });

  it("holds the row until the commit of anything else", async () => {
    const run = await liveRun();
    const others: Record<string, (run: Run) => Promise<unknown>> = {
      "an insert": text("insert into own_call_notes select n from own_call_gate"),
      "a with that writes": text("with w as (insert into own_call_notes select n from own_call_gate returning note) select * from w"),
      "a select that locks": text("select n from own_call_gate for share"),
      // The server lets these through in a read-only transaction.
      "an advisory lock": text("select pg_advisory_xact_lock(n) from own_call_gate"),
      "a notice": text("select pg_catalog.pg_notify('own_call', '') from own_call_gate"),
      "a setting": text("select set_config('lock_timeout', '30s', true) from own_call_gate"),
      "explain analyze": text("explain analyze insert into own_call_notes select n from own_call_gate"),
      "several commands": ({ db }) => db.$client.unsafe("select n from own_call_gate; select 1"),
      // A comment ends with its line, and a mark inside a string or a name is none: neither hides what follows.
      "a second command after a comment": ({ db }) => db.$client.unsafe("select n from own_call_gate -- one\n; select 1"),
      "a lock after a comment": text("select n from own_call_gate -- one\nfor update"),
      "an advisory lock after a comment": text("select n, -- one\rpg_advisory_xact_lock(n) from own_call_gate"),
      "a lock after a mark in a string": text("select n, 'it''s -- not one' from own_call_gate for update"),
      "an advisory lock after a mark in a name": text(`select n as "--", pg_advisory_xact_lock(n) from own_call_gate`),
      "an advisory lock after a mark in a dollar quote": text("select $t$'--$t$, pg_advisory_xact_lock(n) from own_call_gate"),
      "an advisory lock after an escaped quote": text("select E'\\'--', pg_advisory_xact_lock(n) from own_call_gate"),
      "an advisory lock after a mark in a block comment": text("select /* -- */ pg_advisory_xact_lock(n) from own_call_gate"),
      "a cursor": ({ db }) => db.$client.unsafe("declare c cursor with hold for select n from own_call_gate"),
      "a comment first": text("/* select */ select n from own_call_gate"),
      "the driver's own tag": ({ db }) => db.$client`select n from own_call_gate`,
      "a transaction that has only read": ({ db }) => db.transaction(tx => tx.execute(sql`select n from own_call_gate`)),
    };
    const found: Record<string, unknown> = {};
    for (const [name, work] of Object.entries(others)) found[name] = await run.whileOpen(() => work(run), () => run.rowIs("no key update"));
    expect(found).toEqual(Object.fromEntries(Object.keys(others).map(name => [name, { result: "held", answer: "done" }])));
  });

  it("renews the lease while a slow read of the run's own call is open", async () => {
    const run = await liveRun();
    const lost = vi.fn(async () => undefined);
    const guard = startNativeSessionExecutionLeaseRenewal({ ...run, remote: true, onLost: lost });
    closing.push(() => guard.stop().catch(() => undefined));
    const { result, answer } = await run.whileOpen(() => run.db.execute(sql`select n from own_call_gate`), async () => {
      const before = await run.row();
      await renewNativeExecutionLeasesNow(run.db);
      return (await run.row()).leaseExpiresAt!.getTime() - before.leaseExpiresAt!.getTime();
    });
    expect(answer).toBe("done");
    expect(result).toBeGreaterThan(0);
    expect(lost).not.toHaveBeenCalled();
  });

  it("runs a statement that the server refuses as a write once more, and every write once", async () => {
    const run = await liveRun();
    const sent: string[] = [];
    const lifecycle = channel("paperclip.postgres.query.v1");
    const listen = (message: unknown) => {
      const { query, state } = message as { query: { strings: string[] }; state: string };
      const statement = query.strings.join("?").trim().replace(/\s+/g, " ");
      if (state === "executing" && /own_call|native_run_finalizations|^(begin|commit|rollback)/.test(statement)) {
        sent.push(statement.includes("own_call") ? "statement" : statement.includes("native_run_finalizations") ? "check" : statement);
      }
    };
    const steps = async (work: (run: Run) => Promise<unknown>) => {
      sent.length = 0;
      lifecycle.subscribe(listen);
      try { return { answer: await run.call(() => work(run)), sent: [...sent] }; } finally { lifecycle.unsubscribe(listen); }
    };
    const reading = ["begin read only", "check", "statement", "commit"], writing = ["begin", "check", "statement", "commit"];
    const refused = ["begin read only", "check", "statement", "rollback", ...writing];
    // As many steps as before: a read costs no more than a write.
    expect(await steps(text("select n from own_call_gate"))).toEqual({ answer: "done", sent: reading });
    expect(await steps(text("insert into own_call_notes values ('plain')"))).toEqual({ answer: "done", sent: writing });
    expect(await steps(text("with w as (insert into own_call_notes values ('with') returning note) select * from w")))
      .toEqual({ answer: "done", sent: writing });
    expect(await steps(({ db }) => db.execute(sql`select own_call_note(${"function"})`))).toEqual({ answer: "done", sent: refused });
    expect(await steps(text("with f as (select own_call_note('function in with') as n) select n from f"))).toEqual({ answer: "done", sent: refused });
    expect(await steps(text("select nextval('own_call_seq')"))).toEqual({ answer: "done", sent: refused });
    expect(await steps(text("select n into own_call_copy from own_call_gate"))).toEqual({ answer: "done", sent: refused });
    // Any other failure is the statement's own, and final.
    expect(await steps(text("select n / 0 from own_call_gate")))
      .toEqual({ answer: "division by zero", sent: ["begin read only", "check", "statement", "rollback"] });
    expect((await run.outside.execute<{ note: string }>(sql`select note from own_call_notes order by note`)).map(({ note }) => note))
      .toEqual(["function", "function in with", "plain", "with"]);
    expect(Number((await run.outside.execute(sql`select last_value from own_call_seq`))[0]!.last_value)).toBe(3);
    expect(await run.count("own_call_copy")).toBe(1);
  });

  it("writes nothing for a call whose run was taken over during its read", async () => {
    const next = secondController();
    await next.ready;
    const run = await liveRun();
    const { db } = run;
    const refusals: string[] = [];
    const refusal = async (work: () => Promise<unknown>) => refusals.push(await work().then(() => "done", (error: Error) => {
      return error.cause instanceof Error ? error.cause.message : error.message;
    }));
    const { result, answer } = await run.whileOpen(async () => {
      await db.execute(sql`select n from own_call_gate`);
      await refusal(() => db.execute(sql`insert into own_call_notes values ('late')`));
      await refusal(() => db.execute(sql`with w as (insert into own_call_notes values ('late') returning note) select * from w`));
      await refusal(() => db.execute(sql`select own_call_note('late')`));
      await refusal(() => db.transaction(tx => tx.execute(sql`insert into own_call_notes values ('late')`)));
      await refusal(() => db.execute(sql`select n from own_call_gate`));
    }, async () => {
      await run.endLease();
      return next.claim(run.runId);
    });
    expect(result).toMatchObject({ kind: "bootstrap_incomplete", controllerGeneration: 2 });
    expect({ answer, refusals: [...new Set(refusals)], calls: refusals.length }).toEqual({ answer: "done", refusals: ["native_run_call_lease_lost"], calls: 5 });
    expect(await run.count("own_call_notes")).toBe(0);
  }, 90_000);

  it("does not repeat a refused statement for a run that was taken over in between", async () => {
    const next = secondController();
    await next.ready;
    const run = await liveRun();
    const { result, answer } = await run.whileOpen(() => run.db.execute(sql`select own_call_note('late') from own_call_gate`), async () => {
      await run.endLease();
      return next.claim(run.runId);
    });
    expect(result).toMatchObject({ controllerGeneration: 2 });
    expect(answer).toBe("native_run_call_lease_lost");
    expect(await run.count("own_call_notes")).toBe(0);
  }, 90_000);

  // Two takeovers, each a process of its own, after a lease of five seconds: 23 s on a busy test machine.
  it("makes a takeover wait for the commit of a statement that writes, also past the end of the lease", async () => {
    const next = secondController(), last = secondController();
    await Promise.all([next.ready, last.ready]);
    const run = await liveRun();
    await renewNativeSessionExecutionLease({ ...run, leaseTtlMs: 5_000 });
    const { result, answer } = await run.whileOpen(() => run.db.execute(sql`insert into own_call_notes select n from own_call_gate`), async () => {
      await waitForCondition("the lease to run out", async () => (await run.outside.execute(sql`select 1 from native_run_finalizations
        where run_id = ${run.runId} and lease_expires_at < clock_timestamp()`)).length > 0);
      return { claim: await next.claim(run.runId), notes: await run.count("own_call_notes") };
    });
    expect(result).toMatchObject({ claim: { kind: "awaiting_evidence", reason: "recovery_rows_busy" }, notes: 0 });
    expect(answer).toBe("done");
    expect(await run.count("own_call_notes")).toBe(1);
    expect(await last.claim(run.runId)).toMatchObject({ controllerGeneration: 2 });
  }, 90_000);
});
