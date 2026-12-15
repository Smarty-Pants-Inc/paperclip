// The Pi history restore binding against a real Postgres migrated through this
// tree. A start that fails after a failover restore saves the restored harness under the failed run (its runner state
// already acknowledged a reconciled event, so the save must happen). Before 0538 that made the next restore of the
// conversation answer restore_binding_absent forever. The save now carries the restored backup's
// manifest when code proved it unchanged (no provider session opened, same identity and settle claim), and the binding
// names the succeeded run the content came from. Everything else stays strict.
import { randomUUID } from "node:crypto";
import postgres from "postgres";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./test-embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

describeEmbeddedPostgres("Pi history restore binding after a failed start on a restored harness", () => {
  let sql: postgres.Sql;
  let cleanup: (() => Promise<void>) | undefined;
  beforeAll(async () => {
    const database = await startEmbeddedPostgresTestDatabase("paperclip-pi-restore-binding-");
    cleanup = database.cleanup;
    sql = postgres(database.connectionString, { max: 2, onnotice: () => {} });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await sql?.end(); await cleanup?.(); });

  type Case = {
    marker?: "predecessor" | "unknown_manifest" | "other_session"; saverStatus?: string; laterSucceeded?: "admitted" | "unadmitted";
    /** A second failed start on the same conversation: X restored P's backup and failed (saving M_X, marked M_P), then B
     * restored M_X and failed (saving M_B, marked M_X). The value is X's status. */
    earlierFailure?: string;
    /** A marked saver that submitted a turn (its provider opened in some attempt): the last saver, or the earlier one. */
    saverAdmitted?: "last" | "earlier";
    /** A second backup of the scope with the owner's manifest: the hop is ambiguous. */
    fork?: boolean;
  };
  /** One conversation: a succeeded turn P saved backup M_P from lease 'p-box'; turn B started on a fresh box, restored
   * M_P, failed, and its release saved M_B from 'b-box' (now current); turn D runs on 'd-box', stamped from M_B.
   * With earlierFailure, B restored the backup M_X of an earlier failed turn X (itself a marked save of M_P). */
  async function conversation(c: Case) {
    const company = randomUUID(), environment = randomUUID(), agent = randomUUID(), issue = randomUUID();
    const p = randomUUID(), b = randomUUID(), d = randomUUID(), other = randomUUID(), x = randomUUID();
    const nativeSession = randomUUID(), otherSession = randomUUID(), runner = randomUUID(), piSession = randomUUID();
    const scope = "a".repeat(64), mP = `sha256:${"b".repeat(64)}`, mB = `sha256:${"c".repeat(64)}`, mOther = `sha256:${"d".repeat(64)}`, mX = `sha256:${"9".repeat(64)}`;
    const now = Date.now(), at = (s: number) => new Date(now + s * 1000);
    const pFinished = at(-300), lastAdmission = at(-330);
    const stamp = (box: string, authorized: string, manifest: string, completedAt: Date) => ({
      schema: "paperclip.native-harness-backup-stamp.v2", authorizedProviderLeaseId: authorized, sourceProviderLeaseId: box,
      normalizedSessionId: nativeSession, runnerInstanceId: runner, sessionScopeSha256: scope, manifestSha256: manifest,
      completedAt: completedAt.toISOString(),
    });
    await sql`insert into public.companies (id, name, issue_prefix) values (${company}, 'Restore binding', ${`RB-${company}`})`;
    await sql`insert into public.environments (id, name, driver) values (${environment}, ${`Restore binding ${environment}`}, 'sandbox')`;
    await sql`insert into public.agents (id, company_id, name) values (${agent}, ${company}, 'Restore binding')`;
    await sql`insert into public.issues (id, company_id, title) values (${issue}, ${company}, 'Restore binding')`;
    const run = (id: string, status: string, startedAt: Date, finishedAt: Date | null, session = nativeSession) => sql`
      insert into public.heartbeat_runs (id, company_id, agent_id, status, runtime_mode, driver_kind, native_issue_id,
        native_session_id, started_at, finished_at, runner_instance_id, session_id_after)
      values (${id}, ${company}, ${agent}, ${status}, 'native', 'pi_rpc', ${issue}, ${session}, ${startedAt}, ${finishedAt},
        ${runner}, ${piSession})`;
    await run(p, "succeeded", at(-360), pFinished);
    if (c.earlierFailure) await run(x, c.earlierFailure, at(-280), at(-250));
    await run(b, c.saverStatus ?? "failed", at(-200), at(-150));
    await run(d, "running", at(-60), null);
    const later = randomUUID();
    if (c.laterSucceeded) await run(later, "succeeded", at(-120), at(-90));
    await run(other, "succeeded", at(-900), at(-800), otherSession);
    const lease = (runId: string, box: string, status: string, released: Date | null, metadata: unknown) => sql`
      insert into public.environment_leases (company_id, environment_id, issue_id, heartbeat_run_id, provider,
        provider_lease_id, status, released_at, failure_reason, cleanup_status, metadata)
      values (${company}, ${environment}, ${issue}, ${runId}, 'boat', ${box}, ${status}, ${released},
        ${status === "expired" ? "paperclip_runner_destroy_after_turn" : null}, ${status === "expired" ? "success" : null},
        ${sql.json(metadata as postgres.JSONValue)})`;
    await lease(p, "p-box", "expired", pFinished, { nativeHarnessBackup: stamp("p-box", "p-box", mP, pFinished) });
    await lease(b, "b-box", "expired", at(-150), { nativeHarnessBackup: stamp("b-box", "b-box", mB, at(-155)) });
    await lease(d, "d-box", "active", null, { nativeHarnessBackup: stamp("b-box", "d-box", mB, at(-155)) });
    await sql`insert into public.pi_history_restore_allowlist (company_id, environment_id, agent_id, note)
      values (${company}, ${environment}, ${agent}, 'binding test')`;
    const backup = (runId: string, manifest: string, status: string, marker: string | null, scopeDigest = scope) => sql`
      insert into public.native_harness_backups (company_id, issue_id, run_id, scope_digest, manifest_sha256, status,
        reference, restored_from_manifest_sha256)
      values (${company}, ${issue}, ${runId}, ${scopeDigest}, ${manifest}, ${status}, '{}'::jsonb, ${marker})`;
    await backup(p, mP, "superseded", null);
    await backup(other, mOther, "superseded", null, "e".repeat(64));
    const marker = c.marker === "predecessor" ? mP : c.marker === "unknown_manifest" ? `sha256:${"f".repeat(64)}`
      : c.marker === "other_session" ? mOther : null;
    if (c.earlierFailure) await backup(x, mX, "superseded", marker);
    await backup(b, mB, "current", c.earlierFailure && marker === mP ? mX : marker);
    await sql`insert into public.heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, created_at) values
      (${company}, ${p}, ${agent}, 1, 'turn.accepted', ${at(-331)}), (${company}, ${p}, ${agent}, 2, 'turn.started', ${lastAdmission})`;
    const admitted = (run: string, when: Date) => sql`insert into public.heartbeat_run_events (company_id, run_id, agent_id, seq,
      event_type, created_at) values (${company}, ${run}, ${agent}, 1, 'turn.accepted', ${when})`;
    if (c.saverAdmitted === "last") await admitted(b, at(-199));
    if (c.saverAdmitted === "earlier" && c.earlierFailure) await admitted(x, at(-279));
    if (c.fork) await backup(other, mP, "superseded", null);
    if (c.laterSucceeded === "admitted") await sql`insert into public.heartbeat_run_events (company_id, run_id, agent_id, seq,
      event_type, created_at) values (${company}, ${later}, ${agent}, 1, 'turn.accepted', ${at(-119)})`;
    const rows = await sql`select agent_id::text as agent, predecessor_run_id::text as predecessor, finished_at, session_id,
      last_admission_at from public.pi_history_restore_binding(${company}, ${d}, 'd-box')`;
    return { rows, p, agent, piSession, pFinished, lastAdmission };
  }

  it("binds a failed run's unchanged save of the restored harness to the succeeded run it came from", async () => {
    const { rows, p, agent, piSession, pFinished, lastAdmission } = await conversation({ marker: "predecessor" });
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ agent, predecessor: p, session_id: piSession });
    expect(new Date(rows[0]!.finished_at as string).getTime()).toBe(pFinished.getTime());
    expect(new Date(rows[0]!.last_admission_at as string).getTime()).toBe(lastAdmission.getTime());
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("refuses a failed run's save without the marker (its provider session opened, or code did not prove it unchanged)", async () => {
    expect((await conversation({})).rows).toHaveLength(0);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("refuses a marker that names no backup of this conversation's scope (another identity or settle claim)", async () => {
    expect((await conversation({ marker: "unknown_manifest" })).rows).toHaveLength(0);
    expect((await conversation({ marker: "other_session" })).rows).toHaveLength(0);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("binds after two failed starts in a row: the chain of marked saves is followed back to the succeeded run", async () => {
    const { rows, p, agent, piSession } = await conversation({ marker: "predecessor", earlierFailure: "failed" });
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ agent, predecessor: p, session_id: piSession });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("refuses a chain whose earlier saver did not fail, or with a later succeeded run", async () => {
    expect((await conversation({ marker: "predecessor", earlierFailure: "succeeded" })).rows).toHaveLength(0);
    expect((await conversation({ marker: "predecessor", earlierFailure: "running" })).rows).toHaveLength(0);
    expect((await conversation({ marker: "predecessor", earlierFailure: "failed", laterSucceeded: "unadmitted" })).rows).toHaveLength(0);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("refuses a chain whose marked saver submitted a turn, or whose hop is ambiguous", async () => {
    expect((await conversation({ marker: "predecessor", saverAdmitted: "last" })).rows).toHaveLength(0);
    expect((await conversation({ marker: "predecessor", earlierFailure: "failed", saverAdmitted: "last" })).rows).toHaveLength(0);
    expect((await conversation({ marker: "predecessor", earlierFailure: "failed", saverAdmitted: "earlier" })).rows).toHaveLength(0);
    expect((await conversation({ marker: "predecessor", fork: true })).rows).toHaveLength(0);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("refuses a marker on a save whose run did not fail", async () => {
    expect((await conversation({ marker: "predecessor", saverStatus: "succeeded" })).rows).toHaveLength(0);
    expect((await conversation({ marker: "predecessor", saverStatus: "running" })).rows).toHaveLength(0);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  // A marked save must never resurrect an older conversation over a newer one.
  it("refuses a marked save when a later run of this conversation succeeded after the failed saver", async () => {
    expect((await conversation({ marker: "predecessor", laterSucceeded: "admitted" })).rows).toHaveLength(0);
    expect((await conversation({ marker: "predecessor", laterSucceeded: "unadmitted" })).rows).toHaveLength(0);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
