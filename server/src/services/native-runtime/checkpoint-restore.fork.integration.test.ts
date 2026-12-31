import { execFile } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import { randomBytes, randomUUID } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { createRequire } from "node:module";
import { resolve } from "node:path";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import { agentTaskSessions, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { getStorageService } from "../../storage/index.js";
import { resolveNativeControllerRecovery } from "./native-controller-recovery.js";
import { prestageNativeControllers } from "./native-controller-migration.js";
import { readMovedRun, restoreMovedRun, restoreSession, waitForCheckpoint, withRestoredCheckpoint } from "./checkpoint-restore.fork.js";
import { encryptNativeRunnerCheckpointParts, loadNativeRunnerCheckpoint, loadNativeRunnerCheckpointPart, nativeRunnerCheckpointWriter } from "./native-runner-checkpoint.js";
import { encodeCheckpoint, type SavedRecord } from "./checkpoint-file.fork.js";

function barrier() {
  let release!: () => void;
  const promise = new Promise<void>(resolve => { release = resolve; });
  return { promise, resolve: release };
}

describe("a file-backed conversation", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  let intercept: ((key: string) => Promise<number | void>) | undefined;
  afterEach(async () => { intercept = undefined; await t?.close(); });
  const fixture = nativeRestartFixture();
  const store = objectStorage(fixture, { beforeGet: async key => {
    if (key.includes("/runner-checkpoints/")) return intercept?.(key);
  } });

  const binding = (runId: string) => ({ companyId: t.companyId, issueId: t.issueId, runId });
  const run = async (id: string) => (await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
  const records = (id: string) => t.db.execute<SavedRecord>(sql`
    select part, to_char(updated_at at time zone 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US') as at, material::text
    from native_runner_checkpoints where run_id=${id}::uuid and part not in ('header','moved') order by part`);
  async function put(objectKey: string, body: Buffer) {
    await getStorageService().putFile({ companyId: t.companyId, namespace: "runner-checkpoints",
      objectKey, body, contentType: "application/octet-stream", originalFilename: null });
  }
  // Fixture only: replace this disposable server's own completed journal.
  async function fixtureFile(id: string) {
    const saved = await records(id);
    expect(saved.length).toBeGreaterThan(0);
    const { files, marker } = encodeCheckpoint(binding(id), saved);
    for (const [key, file] of files) await put(key, file);
    await t.db.transaction(async tx => {
      await tx.execute(sql`delete from native_runner_checkpoints where run_id=${id}::uuid and part <> 'header'`);
      await tx.insert(nativeRunnerCheckpoints).values({ ...binding(id), part: "moved", material: marker });
    });
    return { files, saved, marker };
  }
  async function firstTurn() {
    t = await sandboxConversation(fixture);
    const server = await t.startController();
    const first = await server.wake();
    expect(first.status).toBe("succeeded");
    expect(await server.pause()).toMatchObject({ closed: 1, failed: 0 });
    expect(store.snapshot().requests.some(r => r.path.includes("/" + first.id + "/") && r.path.includes("/runner-checkpoints/"))).toBe(false);
    return { server, first, thread: (await t.turns())[0]!.thread };
  }
  const markerExists = async (id: string) => Boolean((await t.db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints)
    .where(and(eq(nativeRunnerCheckpoints.runId, id), eq(nativeRunnerCheckpoints.part, "moved"))))[0]);

  async function command(name: string) {
    const script = resolve(import.meta.dirname, "../../../scripts/checkpoint-files.ts");
    const { stdout } = await promisify(execFile)(process.execPath,
      ["--import", createRequire(import.meta.url).resolve("tsx"), script, name, t.companyId], { env: process.env });
    return stdout;
  }

  it("opens the original conversation on a second server, preserving every record and microsecond", async () => {
    const { server, first, thread } = await firstTurn();
    await server.kill();
    const { saved } = await fixtureFile(first.id);
    const next = await t.startController();
    expect((await next.say("And the next month?")).status).toBe("succeeded");
    expect(await markerExists(first.id)).toBe(false);
    expect(JSON.stringify(await records(first.id)) === JSON.stringify(saved)).toBe(true);
    expect(await t.turns()).toEqual([{ thread, before: 0 }, { thread, before: 1 }]);
  }, 240_000);

  it("checks without changing rows, and a database setback after tidy can still restore the original file", async () => {
    const { first } = await firstTurn();
    const { saved } = await fixtureFile(first.id);
    expect(await command("check")).toContain("check complete");
    expect((await records(first.id)).length).toBe(0);
    expect(await markerExists(first.id)).toBe(true);
    const backup = await t.db.select().from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, first.id));
    await t.db.delete(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, first.id));
    expect(await command("tidy")).toContain("no live header; retained");
    await t.db.insert(nativeRunnerCheckpoints).values(backup);
    expect(await command("restore")).toContain("restore complete");
    expect(JSON.stringify(await records(first.id)) === JSON.stringify(saved)).toBe(true);
  }, 240_000);

  it("never opens a delayed answer after a retirement or deletion, even for check", async () => {
    const { first } = await firstTurn();
    await fixtureFile(first.id);
    const reader = channel("paperclip.checkpoint.open");
    let opens = 0;
    const observe = () => { opens++; };
    reader.subscribe(observe);
    try {
      await readMovedRun(t.db, binding(first.id), true);
      expect(opens).toBeGreaterThan(0);
      for (const check of [true, false]) {
        opens = 0;
        const entered = barrier(), release = barrier();
        intercept = async () => { entered.resolve(); await release.promise; };
        const answer = readMovedRun(t.db, binding(first.id), check);
        await entered.promise;
        try {
          await t.db.transaction(async tx => {
            await tx.execute(sql`set local lock_timeout='2s'`);
            if (check) await tx.execute(sql`update native_runner_checkpoints set material='{"schema":"paperclip.native-runner-checkpoint-retirement.v1"}'
              where part='header' and run_id=${first.id}::uuid`);
            else await tx.delete(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, first.id));
          });
        } finally { release.resolve(); }
        if (check) await expect(answer).rejects.toThrow("unreadable");
        else await answer;
        expect(opens).toBe(0);
        expect((await records(first.id)).length).toBe(0);
      }
      expect(await markerExists(first.id)).toBe(false);
    } finally { reader.unsubscribe(observe); }
  }, 240_000);

  it("discards a late piece when another restorer finished, the writer changed a row and the run moved again", async () => {
    const { first } = await firstTurn();
    const { saved } = await fixtureFile(first.id);
    const source = binding(first.id);
    await expect(loadNativeRunnerCheckpoint(t.db, source)).rejects.toThrow("native_runner_checkpoint_moved");
    await expect(loadNativeRunnerCheckpointPart(t.db, source, saved[0]!.part)).rejects.toThrow("native_runner_checkpoint_moved");
    const entered = barrier(), release = barrier();
    intercept = async () => { intercept = undefined; entered.resolve(); await release.promise; };
    const late = readMovedRun(t.db, source);
    await entered.promise;
    let newer;
    try {
      await readMovedRun(t.db, source);
      await t.db.execute(sql`update native_runner_checkpoints set updated_at=updated_at+interval '1 microsecond'
        where run_id=${first.id}::uuid and part=${saved[0]!.part}`);
      newer = await fixtureFile(first.id);
    } finally { release.resolve(); }
    await late;
    expect(await markerExists(first.id)).toBe(false);
    expect((await records(first.id))[0]!.at).toBe(newer.saved[0]!.at);
  }, 240_000);

  it("honors loose rows and removals during fetch, and stopping one waiter does not stop its peer", async () => {
    const { first } = await firstTurn();
    const source = binding(first.id);
    const checkpoint = await loadNativeRunnerCheckpoint(t.db, source);
    const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first.id));
    const write = nativeRunnerCheckpointWriter(t.db, { ...source, authorityRunId: first.id, bootId: owner!.controllerBootId!,
      generation: owner!.controllerGeneration, leaseOwner: "released" });
    const { saved } = await fixtureFile(first.id);
    const entered = barrier(), release = barrier();
    let requests = 0;
    intercept = async () => { requests++; entered.resolve(); await release.promise; };
    const stop = new AbortController();
    const a = restoreMovedRun(t.db, source, stop.signal), b = restoreMovedRun(t.db, source);
    await entered.promise;
    try {
      stop.abort();
      await expect(a).rejects.toThrow();
      await write({ ...checkpoint!, reset: false, workCommandIds: [], changedRecords: new Map(), removedRecords: [saved[0]!.part] });
      await t.db.insert(nativeRunnerCheckpoints).values({ ...source, part: saved[1]!.part, material: JSON.parse(saved[1]!.material),
        updatedAt: new Date(0) });
    } finally { release.resolve(); }
    await b;
    expect(requests).toBe(1);
    const after = await records(first.id);
    expect(after.length).toBe(saved.length - 1);
    expect(after[0]!.at).toBe("1970-01-01T00:00:00.000000");
    // This journal is not whole, on purpose. The check before an upgrade reads every run of this database.
    await t.db.delete(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, first.id));
  }, 240_000);

  it("restarts a partial restore without losing the last piece or exposing the mixed journal", async () => {
    const { first } = await firstTurn();
    const source = binding(first.id);
    const parts = await encryptNativeRunnerCheckpointParts(source, new Map([["extra", randomBytes(1_900_000).toString("base64")]]));
    await t.db.insert(nativeRunnerCheckpoints).values(parts);
    const { files, saved } = await fixtureFile(first.id);
    expect(files.size).toBeGreaterThan(1);
    const [key, bytes] = [...files].at(-1)!;
    await put(key, Buffer.from("damaged"));
    await expect(readMovedRun(t.db, source)).rejects.toThrow("unreadable");
    expect((await records(first.id)).length).toBeGreaterThan(0);
    expect(await markerExists(first.id)).toBe(true);
    await expect(loadNativeRunnerCheckpoint(t.db, source)).rejects.toThrow("native_runner_checkpoint_moved");
    await put(key, bytes);
    await readMovedRun(t.db, source);
    expect(await markerExists(first.id)).toBe(false);
    expect(JSON.stringify(await records(first.id)) === JSON.stringify(saved)).toBe(true);
    // This journal is not whole, on purpose. The check before an upgrade reads every run of this database.
    await t.db.delete(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, first.id));
  }, 240_000);

  it("releases projection locks and retries a predecessor learned behind the session scan", async () => {
    const { server, first } = await firstTurn();
    const second = await server.say("Check next month.");
    expect(second.status).toBe("succeeded");
    expect(await server.pause()).toMatchObject({ closed: 1, failed: 0 });
    const writer = await run(first.id);
    const session = writer.nativeSessionId!;
    await restoreSession(t.db, t.companyId, session);
    await fixtureFile(first.id);
    // A second scan must not fetch the history. This older writer is only
    // needed when a projection actually names it.
    await restoreSession(t.db, t.companyId, session);
    expect(await markerExists(first.id)).toBe(true);
    let inspected = false;
    intercept = async () => {
      await t.db.transaction(async tx => {
        await tx.execute(sql`select 1 from native_run_finalizations where run_id=${first.id}::uuid for update nowait`);
      });
      inspected = true;
    };
    const result = await withRestoredCheckpoint(t.db, () => t.db.transaction(async tx => {
      await tx.execute(sql`select 1 from native_run_finalizations where run_id=${first.id}::uuid for update`);
      return resolveNativeControllerRecovery(tx as unknown as typeof t.db, { ...binding(first.id), agentId: writer.agentId,
        normalizedSessionId: session, currentRunId: second.id });
    }));
    expect(inspected).toBe(true);
    expect(result.kind).toBe("recoverable");
    expect(await markerExists(first.id)).toBe(false);
  }, 240_000);

  it("defers upgrade when a moved journal has no matching recovery metadata", async () => {
    const { first } = await firstTurn();
    await fixtureFile(first.id);
    const signal = AbortSignal.timeout(60_000);
    const before = await prestageNativeControllers(t.db, { signal });
    await t.db.execute(sql`update heartbeat_runs set runner_profile_json=runner_profile_json-'nativeControllerRecovery'
      where id=${first.id}::uuid`);
    const after = await prestageNativeControllers(t.db, { signal });
    expect(after.deferred.moved_recovery_unproven).toBe((before.deferred.moved_recovery_unproven ?? 0) + 1);
    expect(after.unchanged).toBe(before.unchanged - 1);
    expect(await markerExists(first.id)).toBe(true);
  }, 240_000);

  it("continues only the selected conversation when the abandoned one's file is gone", async () => {
    const { server, first, thread } = await firstTurn();
    // Reset the session on this synthetic task, then write a new one.
    await t.db.delete(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, t.companyId),
      eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId)));
    const next = await server.say("Begin another conversation.");
    expect(next.status).toBe("succeeded");
    expect(await server.pause()).toMatchObject({ failed: 0 });
    const selected = (await t.turns()).at(-1)!.thread;
    expect(selected).not.toBe(thread);
    expect((await run(next.id)).nativeSessionId).not.toBe((await run(first.id)).nativeSessionId);
    const old = await fixtureFile(first.id);
    for (const key of old.files.keys()) await getStorageService().deleteObject(t.companyId, key);
    await fixtureFile(next.id);
    const fetched: string[] = [];
    intercept = async key => { fetched.push(key); };
    expect((await server.say("Continue.")).status).toBe("succeeded");
    expect(fetched.length).toBeGreaterThan(0);
    expect(fetched.every(key => key.includes(next.id))).toBe(true);
    expect(await markerExists(first.id)).toBe(true);
    expect((await t.turns()).at(-1)).toMatchObject({ thread: selected, before: 1 });
  }, 240_000);

  it("ends a blocked opening at ten minutes without cancelling another reader or losing the conversation", async () => {
    const { first, server, thread } = await firstTurn();
    await fixtureFile(first.id);
    const entered = barrier(), release = barrier();
    intercept = async () => { entered.resolve(); await release.promise; };
    const other = restoreMovedRun(t.db, binding(first.id));
    await entered.promise;
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      const opening = waitForCheckpoint(stop => restoreMovedRun(t.db, binding(first.id), stop), new AbortController().signal);
      const result = expect(opening).rejects.toThrow("The conversation was kept");
      vi.advanceTimersByTime(600_000);
      await result;
    } finally { vi.useRealTimers(); release.resolve(); }
    await other;
    expect((await server.say("Continue.")).status).toBe("succeeded");
    expect((await t.turns()).at(-1)).toMatchObject({ thread, before: 1 });
  }, 240_000);

  it("starts a second task of the same agent within three seconds during a twenty-second fetch", async () => {
    const { first, server, thread } = await firstTurn();
    const other = randomUUID();
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Check April", status: "in_progress",
      priority: "medium", assigneeAgentId: t.agentId, responsibleUserId: t.owner, createdByUserId: t.owner });
    await fixtureFile(first.id);
    const entered = barrier();
    let finished = false;
    intercept = async () => { entered.resolve(); await delay(20_000); finished = true; };
    const old = server.say("And May?");
    await entered.promise;
    const at = performance.now();
    const otherWake = server.wake(other);
    await expect.poll(async () => (await t.db.select({ started: heartbeatRuns.startedAt }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.issueId, other)))[0]?.started != null, { timeout: 3_000, interval: 25 }).toBe(true);
    expect(performance.now() - at).toBeLessThan(3_000);
    expect(finished).toBe(false);
    await Promise.all([old, otherWake]);
    // No new dispatch request from the test: completion of the file read wakes the original run.
    await expect.poll(async () => (await t.turns()).some(turn => turn.thread === thread && turn.before === 1),
      { timeout: 60_000 }).toBe(true);
  }, 120_000);

  it("lets two controller processes read together but admits the original message only once", async () => {
    const { server, first, thread } = await firstTurn();
    await fixtureFile(first.id);
    const other = await t.startController();
    const one = barrier(), two = barrier(), release = barrier();
    let readers = 0;
    intercept = async () => {
      if (++readers === 1) one.resolve();
      else two.resolve();
      await release.promise;
    };
    const a = server.say("Count the months.");
    await one.promise;
    const b = other.dispatch();
    try { await two.promise; } finally { release.resolve(); }
    const results = await Promise.all([a, b]);
    expect(results[0].id).toBe(results[1].id);
    expect((await run(results[0].id)).status).toBe("succeeded");
    expect(await t.turns()).toEqual([{ thread, before: 0 }, { thread, before: 1 }]);
  }, 240_000);

  it("a controller killed during GET leaves the same unstarted message dispatchable", async () => {
    const { server, first, thread } = await firstTurn();
    await fixtureFile(first.id);
    const one = barrier(), release = barrier();
    intercept = async () => { one.resolve(); await release.promise; };
    void server.say("And next month?");
    await one.promise;
    const [queued] = await t.db.select({ id: heartbeatRuns.id, started: heartbeatRuns.startedAt })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, t.issueId), eq(heartbeatRuns.status, "queued")));
    try { await server.kill(); } finally { release.resolve(); }
    expect(queued?.started).toBeNull();
    intercept = undefined;
    const next = await t.startController();
    expect(await next.dispatch()).toMatchObject({ id: queued!.id, status: "succeeded" });
    expect(await t.turns()).toEqual([{ thread, before: 0 }, { thread, before: 1 }]);
  }, 240_000);

  it("stops automatically at the bound; a new message still uses the first writer", async () => {
    const { server, first, thread } = await firstTurn();
    await fixtureFile(first.id);
    intercept = async () => 403;
    const pending = await server.say("And next month?");
    for (let i = 1; i < 35; i++) expect(await server.dispatch()).toEqual(pending);
    expect(await server.dispatch()).toMatchObject({ status: "cancelled", id: pending.id });
    expect((await run(pending.id)).error).toContain("press Retry or send a message");
    expect(await t.opens()).toEqual([{ event: "start", thread }]);
    intercept = undefined;
    expect((await server.say("Check it now.")).status).toBe("succeeded");
    expect(await t.turns()).toEqual([{ thread, before: 0 }, { thread, before: 1 }]);
  }, 240_000);

  it.each([1, 6])("resumes the same message after a %i minute outage and a server restart", async minutes => {
    const { server, first, thread } = await firstTurn();
    await fixtureFile(first.id);
    intercept = async () => 503;
    const pending = await server.say("What was the earlier month?");
    expect(pending.status).toBe("scheduled_retry");
    expect((await run(pending.id)).error).toContain("Waiting for file storage");
    // Advance only the start of the outage. The service still makes the
    // request, sets the due date and promotes its real scheduled run.
    await t.db.execute(sql`update heartbeat_runs set result_json=jsonb_set(result_json,'{checkpointWait,since}',
      to_jsonb(${Date.now() - minutes * 60_000}::bigint)) where id=${pending.id}::uuid`);
    expect(await server.dispatch()).toEqual(pending);
    expect((await run(pending.id)).error).toContain(minutes === 1 ? "Waiting for file storage" : "cannot be reached");
    await server.kill();
    expect(await t.opens()).toEqual([{ event: "start", thread }]);
    intercept = undefined;
    const next = await t.startController();
    expect(await next.dispatch()).toMatchObject({ id: pending.id, status: "succeeded" });
    expect(await t.turns()).toEqual([{ thread, before: 0 }, { thread, before: 1 }]);
  }, 240_000);

  it("does not lose the writer after the history limit, or treat a missing or damaged file as a fresh start", async () => {
    const { server, first, thread } = await firstTurn();
    const { files } = await fixtureFile(first.id);
    const [key, body] = [...files][0]!;
    intercept = async () => 403;
    const pending = await server.say("And the next month?");
    expect(pending.status).toBe("scheduled_retry");
    expect((await run(pending.id)).error).toContain("rejected");
    const board = await server.serve();
    const message = async () => {
      const response = await fetch(board + "/api/issues/" + t.issueId);
      expect(response.status).toBe(200);
      return (await response.json()).interruption?.retryWait?.message;
    };
    expect(await message()).toContain("rejected");
    for (let i = 1; i < 33; i++) expect(await server.dispatch()).toEqual(pending);
    intercept = undefined;
    await put(key, Buffer.from("damaged"));
    expect(await server.dispatch()).toEqual(pending);
    expect((await run(pending.id)).error).toContain("missing or damaged");
    expect(await message()).toContain("missing or damaged");
    await getStorageService().deleteObject(t.companyId, key);
    expect(await server.dispatch()).toEqual(pending);
    expect((await run(pending.id)).error).toContain("missing or damaged");
    expect(await t.opens()).toEqual([{ event: "start", thread }]);
    await put(key, body);
    expect(await server.dispatch()).toMatchObject({ id: pending.id, status: "succeeded" });
    expect(await t.turns()).toEqual([{ thread, before: 0 }, { thread, before: 1 }]);
  }, 240_000);
});
