// test-budget:allow-standalone-db: The real Runner and box require an isolated native restart fixture.
// Real server, PostgreSQL, Runner, archive and recovery. Only the provider, storage endpoint and model are local fixtures.
import { readFile, stat } from "node:fs/promises";
import { join } from "node:path";
import { asc, eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { environments, heartbeatRunEvents, nativeRunFinalizations } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

describeEmbeddedPostgres("unreadable Git file at the end of a turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  let task: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await task?.close(); });

  const file = async () => {
    const ref = remoteWorkspaceRunReferenceSchema.parse((await task.runs()).at(-1)!.runnerProfileJson?.remoteWorkspace);
    return join(task.boxes.get(ref.providerLeaseId!)!.outside(ref.remoteCwd!), "work/.git/info/exclude");
  };

  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  boxIt.each(["unrepaired", "repaired"])("gives one warning, then accepts the report: %s", async state => {
    // Run in the box's own PID namespace: its command server has no DAC override.
    // Entering the box anew as root for each command would let Git read mode-000 files.
    task = await refusingSandboxTask(fixture, { ownProcesses: true });
    let captures = 0;
    task.provider.needs = async command => {
      // The empty workspace has an initial save before the turn. Count only captures after the repair prompt.
      if (command.includes("canonical=path.join(directory,'captured')") && (await task.refusals()).length) captures++;
      return 0;
    };
    await task.closeGitFileOnNextTurn(state === "repaired");
    const [run] = await task.wake();
    const reports = await task.refusals();
    expect(await task.turns(), run!.error ?? "model never saw the turn").toHaveLength(1);
    expect(reports, run!.error ?? "model did not hear the refusal").toHaveLength(1);
    expect(reports[0]!.text).toContain("work/.git/info/exclude");
    const events = await task.db.select().from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, run!.id)).orderBy(asc(heartbeatRunEvents.seq));
    const [finalization] = await task.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run!.id));
    expect(finalization!.resultId).toBeTruthy();
    const checks = events.filter(e => e.eventType === "workspace.save_check");
    expect(checks.map(e => e.payload)).toMatchObject([{ reason: "unreadable_file", handedBack: true },
      state === "repaired" ? { outcome: "passed" } : { reason: "unreadable_file", handedBack: false }]);
    expect(JSON.stringify([run, checks, finalization])).not.toContain("work/.git/info/exclude");
    expect(captures).toBe(1);
    const original = await file();
    if (state === "repaired") {
      expect(finalization!.phase).toBe("committed");
      // A different sandbox has to read back the nonempty save, not reuse the source.
      await task.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` })
        .where(eq(environments.id, task.environmentId));
      await task.say("Continue with the saved folder.");
      const next = (await task.drain()).at(-1)!;
      expect(next.status, next.error ?? "next turn").toBe("succeeded");
      expect(await file()).not.toBe(original);
      expect(await readFile(await file(), "utf8")).toBe("scratch-file");
    } else {
      expect(finalization).toMatchObject({ phase: "terminal_failure", nextAttemptAt: null });
      await Promise.all(await reconcileRetainedWorkspaces(task.db, environmentRuntimeService(task.db,
        { pluginWorkerManager: task.pluginWorkerManager }), task.heartbeat.resumeRemoteStopComments) ?? []);
      const [hold] = await task.holds();
      expect(readSystemRecovery(hold!.evidence)).toMatchObject({ state: "exhausted", attempts: 1, nextAttemptAt: null,
        failure: { cause: { label: "unreadable_file" } } });
      expect(JSON.stringify(hold)).not.toContain("work/.git/info/exclude");
      expect(captures).toBe(1);
      expect((await stat(original)).mode & 0o777).toBe(0);
    }
  }, 240_000);
});
