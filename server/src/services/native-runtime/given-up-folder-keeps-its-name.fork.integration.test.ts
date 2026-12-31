// Fork: a folder that was given up loses its content, never its name. The person's next message goes on in the saved
// conversation, in a folder of the same name in another box, and the unchecked files stay as they are in the old one. Real
// queue, worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the provider (at its plug-in's
// RPC edge) and the model are stand-ins.
import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { basename, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { eq, inArray, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agents, authUsers, companyMemberships, environmentLeases, executionWorkspaces, heartbeatRuns, issueComments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { aiConnectionService } from "../ai-connections.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "../remote-workspace-epoch-abandonment.js";
import { runOwnerFenceHeldSql } from "../remote-workspace-writer-hold.js";

type Call = (plugin: string, method: string, params: { args?: string[] }, ...rest: unknown[]) => Promise<unknown>;
type Run = typeof heartbeatRuns.$inferSelect;
const WORDS = "Only May, please.", MORE = "And June, please.", PRIVATE = "Her own pension";
/** An AI account that an agent on Pi can use. */
const ROUTED = { provider: "openrouter" as const, method: "api_key" as const, agentIds: [], allAgents: true,
  routing: { kind: "openrouter" as const, protocol: "chat" as const, auth: "bearer" as const, models: [] } };

describeEmbeddedPostgres("a folder given up after a start that was cut off in its preparation", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;

  const workspace = async () => (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.companyId, t.companyId)))
    .find(row => row.sourceIssueId === t.issueId)!;
  const givenUp = async () => ((await workspace()).metadata as { remoteWorkspaceAbandonedEpochs?: { location: { providerLeaseId: string; remoteCwd: string } }[] })
    .remoteWorkspaceAbandonedEpochs ?? [];
  const folder = (run: Run) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
  const outside = ({ providerLeaseId, remoteCwd }: { providerLeaseId: string; remoteCwd: string }) => t.boxes.get(providerLeaseId)!.outside(remoteCwd);
  /** Every file under this path, with the digest of its bytes. */
  const bytes = (root: string) => Object.fromEntries(readdirSync(root, { recursive: true, withFileTypes: true }).filter(item => item.isFile())
    .map(item => join(item.parentPath, item.name)).sort()
    .map(path => [path.slice(root.length + 1), createHash("sha256").update(readFileSync(path)).digest("hex")]));
  const ownerAtWork = async (runId: string) => (await t.db.select({ held: runOwnerFenceHeldSql() }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.held;

  /** The regular pass over what ended owners left behind, on another server: it shares nothing with this one but the database. */
  async function passOfAnotherServer(): Promise<{ settled: number }> {
    const here = (path: string) => fileURLToPath(new URL(path, import.meta.url));
    const { stdout } = await promisify(execFile)(process.execPath, [here("../../../node_modules/tsx/dist/cli.mjs"),
      here("../../__tests__/helpers/ownership-pass-process.fork.ts"), fixture.current.temporary.connectionString], { timeout: 60_000, maxBuffer: 16 << 20 });
    return JSON.parse(stdout.split("\n").find(line => line.startsWith("OWNERSHIP "))!.slice("OWNERSHIP ".length));
  }

  /** From the first command on the agent's files the provider is down, until `end`. */
  function outage() {
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    let down = false;
    manager.call = async (plugin, method, params, ...rest) => {
      const first = !down && method === "environmentExecute" && (params.args ?? []).join(" ").includes("const cwd=fs.realpathSync(");
      if (!down && !first) return call(plugin, method, params, ...rest);
      down = true;
      if (first) await call(plugin, method, params, ...rest);
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: method === "environmentExecute"
        ? "Boat command result_unconfirmed, evidence=unknown (possibly ran)." : "Boat request failed: 502 Bad Gateway" });
    };
    return () => { manager.call = call; };
  }

  /** Two finished turns, the conversation saved. The start after them runs the task's set-up command, which writes into the
   * folder, and falls. Nobody can prove the files unchanged, so another server's pass gives the folder up. */
  async function folderGivenUp() {
    for (const words of ["Check March.", "Check April too."]) { await t.say(words); await t.drain(); }
    const saved = (await t.runs())[1]!;
    expect(saved.status, saved.error ?? "second turn").toBe("succeeded");
    await expect.poll(async () => t.db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(eq(nativeHarnessBackups.status, "current")),
      { timeout: 30_000 }).toContainEqual({ runId: saved.id });
    // The box falls asleep, so the next start prepares the folder again.
    const lease = eq(environmentLeases.providerLeaseId, folder(saved).providerLeaseId);
    await expect.poll(async () => {
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(lease);
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      return (await t.db.select().from(environmentLeases).where(lease)).some(row =>
        (row.metadata as { remoteExecutionTermination?: { state?: string } }).remoteExecutionTermination?.state === "stopped");
    }, { timeout: 60_000 }).toBe(true);
    const { id, metadata } = await workspace();
    await t.db.update(executionWorkspaces).set({ metadata: { ...metadata, config: { ...(metadata as { config?: object }).config,
      runtimeProvisionCommand: "echo made >> provisioned.txt" } } }).where(eq(executionWorkspaces.id, id));
    const providerBack = outage();
    try {
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await t.wake();
      const fallen = (await t.runs())[2]!;
      expect(fallen).toMatchObject({ status: "failed", errorCode: "adapter_failed", runtimeMode: "legacy", nativeSessionId: null });
      await expect.poll(() => ownerAtWork(fallen.id), { timeout: 60_000 }).toBe(false);
      await passOfAnotherServer();
    } finally { providerBack(); }
    const [place, ...rest] = await givenUp();
    expect(rest).toEqual([]);
    expect(place!.location).toMatchObject({ providerLeaseId: folder(saved).providerLeaseId, remoteCwd: folder(saved).remoteCwd });
    const before = bytes(outside(place!.location));
    expect(Object.keys(before), "the files nobody checked").toContain("provisioned.txt");
    return { saved, old: place!.location, before };
  }

  /** The server's own work, until a turn has heard these words. */
  async function answered(words: string) {
    await expect.poll(async () => {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await t.drain();
      return await t.heard(words) > 0 && (await t.runs()).every(run => ["succeeded", "failed", "cancelled"].includes(run.status));
    }, { timeout: 90_000, interval: 250 }).toBe(true);
    return (await t.runs()).at(-1)!;
  }
  const seen = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${JSON.stringify(run.runnerProfileJson?.remoteWorkspace ?? null)} ${run.error ?? ""}`).join("\n");

  async function onTask(body: () => Promise<void>) {
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    t.provider.reopenRecordedFolder = true;
    try { await t.worksInFolder(); await body(); } finally { await t.close(); }
  }

  boxIt("the person's next messages go on in the saved conversation, in a folder of the same name in another box", () => onTask(async () => {
    const { saved, old, before } = await folderGivenUp();
    await t.say(WORDS);
    const last = await answered(WORDS), runs = await seen();
    expect.soft(last.status, runs).toBe("succeeded");
    expect.soft(last.nativeSessionId, runs).toBe(saved.nativeSessionId);
    expect.soft(basename(folder(last).remoteCwd), runs).toBe(basename(old.remoteCwd));
    expect.soft(folder(last).providerLeaseId, "another box").not.toBe(old.providerLeaseId);
    expect.soft((await t.turns()).map(turn => turn.before), "each turn knew every turn before it").toEqual([0, 1, 2]);
    expect.soft(readFileSync(join(outside(folder(last)), "ledger.txt"), "utf8"), "it began from the last saved files").toBe("turn 1\nturn 2\nturn 3\n");
    expect.soft(bytes(outside(old)), "the old box keeps the unchecked files byte for byte").toEqual(before);
    // The new box is lost afterwards. The start after it must not end in the old one either.
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    t.provider.resume = () => "expired";
    await t.say(MORE);
    const next = await answered(MORE), later = await seen();
    expect.soft(next.status, later).toBe("succeeded");
    expect.soft(next.nativeSessionId, later).toBe(saved.nativeSessionId);
    expect.soft(folder(next).providerLeaseId, "not the old box").not.toBe(old.providerLeaseId);
    expect.soft((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2, 3]);
    expect(bytes(outside(old)), "still byte for byte").toEqual(before);
  }), 240_000);

  /** The agent works on the company's own AI key, as real ones do. */
  async function onCompanyKey() {
    const key = await aiConnectionService(t.db).save(t.companyId, t.owner, { ...ROUTED, ownership: "shared", name: "Company key",
      apiKey: "fixture-company-key" }, "fixture-company-key");
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"model":"openrouter/example/first"}'::jsonb`,
      runtimeConfig: { aiConnection: { provider: "openrouter", method: "api_key", mode: "shared", ...key } } }).where(eq(agents.id, t.agentId));
  }

  async function anotherPersonSays(body: string, ownAccount = false) {
    const person = randomUUID();
    await t.db.insert(authUsers).values({ id: person, name: "Another", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: person, principalType: "user", status: "active", membershipRole: "owner" });
    if (ownAccount) await aiConnectionService(t.db).save(t.companyId, person, { ...ROUTED, ownership: "personal", name: "Own key",
      apiKey: "fixture-own-key" }, "fixture-own-key");
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: person, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    return person;
  }

  /** So many more folders of this task were given up and then released, each in a box of its own that is gone. */
  async function givenUpSince(saved: Run, times: number) {
    const { id } = await workspace();
    for (let n = 0; n < times; n++) await t.db.transaction(async tx => {
      const [row] = await tx.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, id)), current = readRemoteWorkspaceAuthority(row!.metadata)!;
      const location = { environmentId: t.environmentId, leaseId: randomUUID(), providerLeaseId: `gone-${n}`, remoteCwd: `/box/.paperclip-workspaces/${id}-${current.epoch}-${randomUUID()}` };
      const released = { reason: "discarded", releasedAt: new Date().toISOString(), actorType: "user", actorId: t.owner };
      await tx.update(executionWorkspaces).set({ metadata: { ...row!.metadata, remoteWorkspace: { ...current, writerRunId: saved.id, dirty: true, location },
        remoteWorkspaceAbandonedEpochs: (row!.metadata!.remoteWorkspaceAbandonedEpochs as object[]).map(receipt => ({ released, ...receipt })) } }).where(eq(executionWorkspaces.id, id));
      await abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId: t.companyId, workspaceId: id, runId: saved.id, epoch: current.epoch, snapshotId: current.snapshotId, location });
    });
  }

  // The record of given-up folders keeps its newest released entries only. The name must stay refused all the same: this restore
  // would replace the folder, because an earlier turn saved it once.
  boxIt.each([22, 26])("never uses the name again in the box of the unchecked files, however many folders were given up since: %s", times => onTask(async () => {
    const { saved, old, before } = await folderGivenUp();
    await givenUpSince(saved, times);
    // Twenty released ones and the last, which is still held.
    expect.soft(await givenUp(), "the record has a fixed length").toHaveLength(21);
    t.provider.handsOut = old.providerLeaseId;
    await t.say(WORDS);
    await expect.poll(async () => {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      return (await t.drain()).slice(3).some(run => ["succeeded", "failed"].includes(run.status));
    }, { timeout: 60_000 }).toBe(true);
    const last = (await t.runs())[3]!, runs = await seen();
    expect.soft(bytes(outside(old)), "the unchecked files are byte for byte the same").toEqual(before);
    expect.soft(folder(last).providerLeaseId, "the same box").toBe(old.providerLeaseId);
    expect(basename(folder(last).remoteCwd), runs).not.toBe(basename(old.remoteCwd));
  }), 240_000);

  // A box that nobody has worked in before holds nothing under that name, whatever the record has forgotten.
  boxIt("still goes on in the saved conversation in a new box when the record is full", () => onTask(async () => {
    const { saved, old, before } = await folderGivenUp();
    await givenUpSince(saved, 26);
    await t.say(WORDS);
    const last = await answered(WORDS), runs = await seen();
    expect.soft(last.nativeSessionId, runs).toBe(saved.nativeSessionId);
    expect.soft(basename(folder(last).remoteCwd), runs).toBe(basename(old.remoteCwd));
    expect.soft(folder(last).providerLeaseId, "another box").not.toBe(old.providerLeaseId);
    expect.soft((await t.turns()).map(turn => turn.before), "each turn knew every turn before it").toEqual([0, 1, 2]);
    expect(bytes(outside(old)), "the old box keeps the unchecked files byte for byte").toEqual(before);
  }), 240_000);

  // The person chooses another model while the server's next try waits. A save opens in another box only with the model it had, so a
  // healthy task that loses its box begins a new conversation there too. What matters: it answers, by itself.
  boxIt("answers with the newly chosen model when the saved conversation does not fit it", () => onTask(async () => {
    const { saved, old, before } = await folderGivenUp();
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"model":"example/second"}'::jsonb` }).where(eq(agents.id, t.agentId));
    await t.say(WORDS);
    const last = await answered(WORDS), runs = await seen();
    expect.soft(last.status, runs).toBe("succeeded");
    expect.soft(last.nativeSessionId, runs).not.toBe(saved.nativeSessionId);
    expect.soft(basename(folder(last).remoteCwd), runs).not.toBe(basename(old.remoteCwd));
    // The same box woke up in the folder that was given up. The new one stands beside it, not in it, so another box can have it too.
    expect.soft(folder(last).providerLeaseId, runs).toBe(old.providerLeaseId);
    expect.soft(dirname(folder(last).remoteCwd), runs).toBe(dirname(old.remoteCwd));
    expect.soft(await t.heard(WORDS)).toBe(1);
    expect(bytes(outside(old)), "the old box keeps the unchecked files byte for byte").toEqual(before);
  }), 240_000);

  boxIt("begins a new conversation in a folder with a new name after Reset Sessions, and stays in it", () => onTask(async () => {
    const { saved, old, before } = await folderGivenUp();
    await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
    await t.say(WORDS);
    const last = await answered(WORDS), runs = await seen();
    expect.soft(last.status, runs).toBe("succeeded");
    expect.soft(last.nativeSessionId, runs).not.toBe(saved.nativeSessionId);
    expect.soft((await t.turns()).at(-1)!.before, "the turns it knows").toBe(0);
    expect.soft(basename(folder(last).remoteCwd), runs).not.toBe(basename(old.remoteCwd));
    // A new conversation needs no folder of a certain name, only the saved files. It leaves the box of the unchecked ones.
    expect.soft(folder(last).providerLeaseId, runs).not.toBe(old.providerLeaseId);
    expect.soft(bytes(outside(old)), "the old box keeps the unchecked files byte for byte").toEqual(before);
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    t.provider.resume = () => "expired";
    await t.say(MORE);
    const next = await answered(MORE), later = await seen();
    expect.soft(next.nativeSessionId, later).toBe(last.nativeSessionId);
    expect((await t.turns()).at(-1)!.before, "the turns it knows in another box").toBe(1);
  }), 240_000);

  /** The first person's turns read as her. The stand-in model calls no tool, so a trigger writes the row that the native read path
   * writes before such a read (recordPersonScopedRead). */
  const readsAsItsPerson = () => t.db.execute(sql.raw(`
    create or replace function given_up_person_read() returns trigger language plpgsql as $$ begin
      insert into person_scoped_reads (company_id, run_id, first_source) values (new.company_id, new.run_id, 'get_task_context') on conflict do nothing;
      return new; end $$;
    drop trigger if exists given_up_person_read on heartbeat_run_events;
    create trigger given_up_person_read after insert on heartbeat_run_events for each row
      when (new.event_type = 'turn.started' and new.agent_id = '${t.agentId}') execute function given_up_person_read();`));

  // Who may go on in the conversation is decided where it is on every task, before the folder is chosen. So another person gets
  // after a folder was given up what he gets on a healthy task: the same conversation, or a new one with an AI account of his own,
  // or where the conversation holds what was read with the first person's access. Her private task stays out of his text.
  boxIt.each([["on the company's AI key goes on in it", false, false], ["with an AI account of his own begins a new one", true, false],
    ["begins a new one where it had read as the first person", false, true]] as const)(
    "another person %s, as on a healthy task", async (_what, ownAccount, readAsPerson) => {
      const anew = ownAccount || readAsPerson;
      for (const healthy of [true, false]) await onTask(async () => {
        await onCompanyKey();
        if (readAsPerson) await readsAsItsPerson();
        await t.db.insert(issues).values({ companyId: t.companyId, parentId: t.issueId, title: PRIVATE, visibility: "private", status: "todo",
          createdByUserId: t.owner, responsibleUserId: t.owner });
        const given = healthy ? null : await folderGivenUp();
        if (healthy) for (const words of ["Check March.", "Check April too."]) { await t.say(words); await t.drain(); }
        const saved = (await t.runs())[1]!;
        expect(saved.status, saved.error ?? "second turn").toBe("succeeded");
        // The server's own next try would be the first person's run. Without one, the other person's message starts a run of his own.
        await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(inArray(heartbeatRuns.status, ["scheduled_retry", "queued"]));
        const person = await anotherPersonSays(WORDS, ownAccount);
        const last = await answered(WORDS), turn = (await t.turns()).at(-1)!, runs = await seen();
        expect.soft(last, runs).toMatchObject({ status: "succeeded", responsibleUserId: person });
        expect.soft(last.nativeSessionId === saved.nativeSessionId, runs).toBe(!anew);
        expect.soft(turn.before, "the turns it knows").toBe(anew ? 0 : 2);
        if (given) {
          expect.soft(basename(folder(last).remoteCwd) === basename(folder(saved).remoteCwd), runs).toBe(!anew);
          expect.soft(bytes(outside(given.old)), "the old box keeps the unchecked files byte for byte").toEqual(given.before);
        }
        expect.soft(turn.text, "his text names her private task").not.toContain(PRIVATE);
      });
    }, 240_000);
});
