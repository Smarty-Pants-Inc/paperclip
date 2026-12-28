// Fork: the answer of a save got lost, but the sandbox went on with it, and the save is tried again. Both pack the folder, and
// only one copy gets the name they share. The later save may keep its note "nothing has changed since" only for a copy with the
// files that it has packed itself. Real queue, PostgreSQL, executor, Runner, storage and packing; the provider is a stand-in at
// its plug-in RPC edge, and its sandbox is slow at one step of the packing.
import { mkdir, mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { and, desc, eq, inArray } from "drizzle-orm";
import { expect } from "vitest";
import { activityLog, environmentLeases, executionWorkspaces, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { getStorageService } from "../../storage/index.js";
import { restoreRemoteWorkspaceArchive } from "../remote-workspace-snapshot-archive.js";
import { getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } from "../remote-workspace-snapshot-storage.js";

const LATE = "written-late.txt";

describeEmbeddedPostgres("two saves of one turn at once", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  /** The packing as a server from before this rule sends it: it always keeps its note, in the older form. */
  const older = (script: string) => script.replace("&&result.manifestDigest===own.manifestDigest", "").replaceAll("workspace-capture-cache.v2", "workspace-capture-cache.v1");
  /** Without this look, a new wording of the condition would leave this server's own script in place, and the case would prove nothing. */
  const isOlder = (script: string) => script.includes("if(before?.settled){") && script.includes("workspace-capture-cache.v1") && !script.includes("workspace-capture-cache.v2");

  boxIt.each([
    ["a file written between the two packs is in the save of the next turn, which changes nothing", true, false],
    ["so it is when an older server made the later save and left its note in the sandbox", true, true],
    ["two packs of the same files end as one save, and the next turn uses it again", false, false],
  ] as const)("%s", async (_name, writesBetween, olderServer) => {
    const t = await refusingSandboxTask(fixture);
    const { companyId, db } = t;
    let works: Promise<void> | undefined;
    const steps = await mkdtemp(join(fixture.current.runtimeRoot, "steps-"));
    const at = (save: number, step: "packs" | "go") => join(steps, `${save}-${step}`);
    const go = (save: number) => writeFile(at(save, "go"), "");
    try {
      t.provider.reopenRecordedFolder = true;
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");

      // Each packing waits once it has seen that no copy is there yet and has made its own folder.
      let saves = 0, sent = "";
      let lost: Promise<unknown> | undefined;
      t.provider.around = async (args, run) => {
        if (args[0] !== "-e" || !args[2]?.endsWith("/archive.cjs") || !args[4]?.includes("/workspace-snapshots/")) return run();
        const save = ++saves, slow = join(steps, `${save}.cjs`);
        await writeFile(slow, `const fs = require("node:fs"), { mkdtemp } = fs.promises;
fs.promises.mkdtemp = async (...input) => {
  const made = await mkdtemp(...input);
  fs.writeFileSync(${JSON.stringify(at(save, "packs"))}, "");
  while (!fs.existsSync(${JSON.stringify(at(save, "go"))})) await new Promise(resolve => setTimeout(resolve, 20));
  return made;
};\n`);
        if (olderServer) sent = args[1] = older(args[1]!);
        args.unshift("-r", slow);
        const packed = run();
        if (save > 1) return packed;
        lost = packed;
        void packed.catch(() => undefined);
        await expect.poll(() => existsSync(at(1, "packs")), { timeout: 30_000 }).toBe(true);
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command got no answer" });
      };
      await t.writeMonthOnNextTurn();
      await t.say("Check April.");
      await t.drain();
      if (olderServer) expect(isOlder(sent), "the packing script is the older server's").toBe(true);
      const run = (await t.runs()).at(-1)!;
      const folder = remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
      const inBox = (name: string) => join(t.boxes.get(folder.providerLeaseId!)!.outside(folder.remoteCwd!), name);
      const note = inBox(".paperclip-runtime/workspace-capture-cache/record.json");
      const [due] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id));
      expect(due).toMatchObject({ phase: "retryable_failure", failureCode: "native_workspace_sync_out_failed" });

      // The server goes on by itself: it saves again while the first packing still runs in the sandbox, ends the turn and keeps
      // the sandbox for the next one.
      const state = async () => {
        const [row] = await db.select({ phase: nativeRunFinalizations.phase, lease: environmentLeases.status }).from(nativeRunFinalizations)
          .innerJoin(environmentLeases, eq(environmentLeases.heartbeatRunId, nativeRunFinalizations.runId)).where(eq(nativeRunFinalizations.runId, run.id));
        return row!;
      };
      works = serverWorksUntil(t, async () => { const { phase, lease } = await state(); return phase === "committed" && lease !== "active"; }, 150_000);
      await expect.poll(() => existsSync(at(2, "packs")), { timeout: 90_000 }).toBe(true);
      await go(1);
      expect(await lost).toMatchObject({ exitCode: 0 });
      if (writesBetween) await writeFile(inBox(LATE), "written between the two packs\n");
      // The first save can have left the same note. Without it, the next turn finds only what the later one has written.
      else await rm(note, { force: true });
      // A folder that changed less than two seconds ago gets no note at all.
      const newest = Math.max(...await Promise.all((await readdir(inBox("."))).filter(name => name !== ".paperclip-runtime")
        .map(async name => (await stat(inBox(name))).ctimeMs)));
      await expect.poll(() => Date.now() - newest, { timeout: 30_000 }).toBeGreaterThan(2_500);
      await go(2);
      await works;
      if (olderServer) expect(await readFile(note, "utf8")).toContain("workspace-capture-cache.v1");
      expect(saves).toBe(2);
      expect(await state()).toEqual({ phase: "committed", lease: "retained" });

      /** The files of the task's newest save, as a new sandbox would get them. */
      const stored = async () => {
        const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, folder.workspaceId));
        const { snapshotId } = workspace!.metadata!.remoteWorkspace as { snapshotId: string };
        const reference = (await getWorkspaceSnapshot(db, { companyId, workspaceId: folder.workspaceId, snapshotId }))!;
        const files = await mkdtemp(join(steps, "stored-")), archivePath = join(files, "archive"), targetDir = join(files, "files");
        await mkdir(targetDir);
        await loadWorkspaceSnapshotArchive({ storage: getStorageService(), reference, targetPath: archivePath, bypassCache: true });
        await restoreRemoteWorkspaceArchive({ archivePath, targetDir, expectedManifestDigest: reference.manifestDigest });
        return contents(targetDir);
      };
      const contents = async (root: string) => Object.fromEntries(await Promise.all((await readdir(root, { recursive: true, withFileTypes: true }))
        .filter(entry => entry.isFile() && !entry.parentPath.includes(".paperclip-runtime"))
        .map(async entry => { const file = join(entry.parentPath, entry.name); return [file.slice(root.length), await readFile(file, "utf8")]; })));

      // The next turn runs in the same sandbox and changes nothing.
      t.provider.around = undefined;
      await t.say("And May.");
      const next = (await t.drain()).at(-1)!;
      expect(next.status, next.error ?? "next turn").toBe("succeeded");
      expect(t.boxes.size).toBe(1);
      const inFolder = await contents(inBox("."));
      expect((await readdir(inBox("."))).includes(LATE)).toBe(writesBetween);
      expect(await stored()).toEqual(inFolder);
      const [saved] = await db.select({ action: activityLog.action }).from(activityLog).where(and(eq(activityLog.runId, next.id),
        inArray(activityLog.action, ["workspace.snapshot_saved", "workspace.snapshot_skipped_unchanged"]))).orderBy(desc(activityLog.createdAt)).limit(1);
      expect(saved?.action).toBe(writesBetween ? "workspace.snapshot_saved" : "workspace.snapshot_skipped_unchanged");
      // The same files are not even packed again: the note says that nothing has changed.
      const [save] = await db.select({ metadata: workspaceOperations.metadata }).from(workspaceOperations).where(and(
        eq(workspaceOperations.heartbeatRunId, next.id), eq(workspaceOperations.phase, "remote_workspace_snapshot")));
      expect((save!.metadata!.saveTiming as { unchangedTree?: true }).unchangedTree ?? false).toBe(!writesBetween);
    } finally {
      await Promise.all([go(1), go(2)]);
      await works?.catch(() => undefined);
      await t.close();
    }
  }, 240_000);
});
