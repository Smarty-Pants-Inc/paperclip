// play.mts <state file> <command> [arguments]: the runs of one task in made-up sandboxes, with the product's own functions against the server's database and store.
import { randomBytes, randomUUID } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import fs from "node:fs/promises";
import path from "node:path";
import { desc, eq } from "drizzle-orm";
import { agents, authUsers, companies, companyMemberships, createDb, issues, environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots as snapshots, heartbeatRuns, workspaceOperations } from "@paperclipai/db";
const R = process.env.PLAY_REPO!, at = (file: string) => import(`${R}/server/src/${file}`);
const { box } = await at("__tests__/helpers/workspace-box.ts"), { environmentService } = await at("services/environments.ts");
const { currentControllerProcessStamp } = await at("services/controller-process-identity.ts"), { getStorageService } = await at("storage/index.ts");
const { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace } = await at("services/remote-workspaces.ts");
const [stateFile, command, ...args] = process.argv.slice(2) as [string, string, ...string[]];
const state = existsSync(stateFile) ? JSON.parse(readFileSync(stateFile, "utf8")) : { boxes: {} };
const db = createDb(process.env.DATABASE_URL!), storage = getStorageService(), dir = path.dirname(stateFile);
const say = (value: unknown) => { writeFileSync(stateFile, JSON.stringify(state)); process.stdout.write(`\n@@${JSON.stringify(value)}\n`); process.exit(0); };
if (command === "company") {
  // The made-up company and the test user's membership in it, as the test helpers put them there.
  const [email] = args as [string], companyId = randomUUID(), [user] = await db.select().from(authUsers).where(eq(authUsers.email, email));
  await db.insert(companies).values({ id: companyId, name: "TEST small saves", issuePrefix: "TSS" });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user!.id, status: "active", membershipRole: "owner" });
  say({ companyId });
}
if (command === "issue") {
  const [companyId, title, workspaceId] = args as [string, string, string?], id = randomUUID();
  await db.insert(issues).values({ id, companyId, title, status: "backlog", identifier: `TSS-${id.slice(0, 6)}`, ...(workspaceId ? { executionWorkspaceId: workspaceId } : {}) });
  say({ id });
}
if (command === "new") {
  const [companyId, issueId] = args as [string, string]; Object.assign(state, { companyId, issueId, agentId: randomUUID(), environmentId: randomUUID() });
  await db.insert(agents).values({ id: state.agentId, companyId, name: "TEST worker", adapterType: "paperclip_runner", status: "paused" });
  await db.insert(environments).values({ id: state.environmentId, name: `sandbox-${state.environmentId}`, driver: "sandbox", config: { provider: "fake", image: "test", reuseLease: true } });
  say(state);
}
const { createHash } = await import("node:crypto"), { createReadStream } = await import("node:fs");
/** Every path of a folder with its kind, rights and content. Git's index is left out: it has file times. */
async function sums(root: string) {
  const seen: Record<string, string> = {};
  for (const entry of await fs.readdir(root, { recursive: true, withFileTypes: true })) {
    const file = path.join(entry.parentPath, entry.name), name = path.relative(root, file); if (name.startsWith(".paperclip-runtime")) continue;
    if (entry.isFile()) { const hash = createHash("sha256"); for await (const part of createReadStream(file)) hash.update(part); seen[name] = `${((await fs.stat(file)).mode & 0o777).toString(8)} ${hash.digest("hex")}`; }
    else seen[name] = entry.isDirectory() ? "folder" : `link ${await fs.readlink(file)}`;
  }
  return JSON.stringify(Object.entries(seen).sort(([a], [b]) => a < b ? -1 : 1));
}
if (command === "turn") {
  const big = Boolean(process.env.PLAY_BIG), began = performance.now();
  const timingOf = async (run: string) => { const [op] = await db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, run)).orderBy(desc(workspaceOperations.startedAt)).limit(1);
    const t = op?.metadata?.saveTiming as (Record<string, number> & { storage?: unknown }) | undefined; return t && { captureMs: t.captureMs, admissionMs: t.admissionMs, transferMs: t.transferMs, uploadMs: t.uploadMs, publishMs: t.publishMs, streamedBytes: (t.storage as { streamedBytes?: number } | undefined)?.streamedBytes ?? 0 }; };
  // turn <what> [new]: `what` is a file to write, "nothing", or "large"; "new": in a new sandbox.
  const [what, where] = args as [string, string?], { companyId, issueId, agentId, environmentId } = state, runId = randomUUID(), config = { provider: "fake", image: "test", reuseLease: true };
  const id = where === "new" || !state.box ? `sandbox://fake/${randomUUID()}` : state.box as string, folder = state.boxes[id] ??= await fs.mkdtemp(path.join(dir, "box-"));
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running", startedAt: new Date(), controllerProcess: currentControllerProcessStamp() });
  // The process of a turn ends here with its sandbox still held, so the server takes that sandbox over, as after a crash. The next turn waits until it's free again.
  const leases = environmentService(db), waiting = performance.now(); let lease, taken: string | undefined;
  for (;;) {
    const [previous] = await db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, id)).orderBy(desc(environmentLeases.createdAt)).limit(1);
    if (previous?.status === "active") await leases.releaseLease(previous.id, "released", { cleanupStatus: "success", expectedState: { status: "active", pendingCleanupAttemptId: null } });
    try {
      lease = await leases.acquireLease({ companyId, environmentId, heartbeatRunId: runId, issueId, provider: "fake", providerLeaseId: id, leasePolicy: "reuse_by_environment",
        metadata: { driver: "sandbox", ...config, agentId }, ...(previous ? { replacesReusableLeaseId: previous.id, executionWorkspaceId: previous.executionWorkspaceId } : {}) }); break;
    } catch (error) {
      const [now] = previous ? await db.select().from(environmentLeases).where(eq(environmentLeases.id, previous.id)) : []; taken = `${now?.status} ${now?.failureReason ?? ""}`.trim();
      if ((error as { status?: number }).status !== 409 || !previous || performance.now() - waiting > 180_000) { process.stderr.write(`the last sandbox is ${taken}\n`); throw error; }
      await new Promise(resolve => setTimeout(resolve, 1_000));
    }
  }
  const waited = taken && { sandboxWas: taken, seconds: Math.round((performance.now() - waiting) / 1_000) };
  const workspace = await reserveRemoteWorkspace({ db, storage, companyId, issueId, runId, agentId, environmentId, projectId: null, projectWorkspaceId: null, existingWorkspaceId: null, source: { kind: "empty" } });
  const ready = await prepareRemoteWorkspace({ db, storage, workspace, runId, lease, target: box(folder, lease) });
  const startSeconds = Math.round((performance.now() - began) / 100) / 10, same = big && state.sums ? await sums(ready.remoteRoot) === readFileSync(state.sums, "utf8") : undefined;
  if (what === "huge") {
    const GB = Number(process.env.PLAY_GB ?? 5); await fs.mkdir(path.join(ready.remoteRoot, "data")); await fs.mkdir(path.join(ready.remoteRoot, "small"));
    for (let i = 0; i < GB * 50; i++) await fs.writeFile(path.join(ready.remoteRoot, `data/${i}.bin`), randomBytes(20_000_000));
    for (let i = 0; i < 20_000; i++) await fs.writeFile(path.join(ready.remoteRoot, `small/${i}.txt`), `${i} ${randomUUID()}\n`);
  } else if (what === "moves") {
    const at = (name: string) => path.join(ready.remoteRoot, name);
    await fs.rm(at("data/1.bin")); await fs.rename(at("small/1.txt"), at("small/renamed.txt")); await fs.rm(at("small/2.txt")); await fs.mkdir(at("small/2.txt")); await fs.writeFile(at("small/2.txt/inside"), "a folder now\n"); await fs.chmod(at("small/3.txt"), 0o755);
  } else if (what === "large") await fs.writeFile(path.join(ready.remoteRoot, "large.bin"), randomBytes(4 * 1024 * 1024));
  else if (what !== "nothing") await fs.writeFile(path.join(ready.remoteRoot, what), `${what} ${randomUUID()}\n`);
  // What this process writes to the disk during the save. The made-up sandbox captures here too, and that is one folder more than on a real one.
  const wrote = () => Number(/^write_bytes: (\d+)/m.exec(readFileSync("/proc/self/io", "utf8"))![1]), writtenBefore = wrote();
  const saving = performance.now(), saved = await saveRemoteWorkspace({ db, storage, workspace: ready.workspace, runId, lease: ready.lease, target: box(folder, ready.lease), assertOwned: async () => undefined });
  const writtenMB = Math.round((wrote() - writtenBefore) / 1_000_000);
  await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
  const [row] = await db.select().from(snapshots).where(eq(snapshots.id, saved.snapshotId));
  state.box = id; state.root = ready.remoteRoot; state.workspaceId = workspace.id;
  const saveSeconds = Math.round((performance.now() - saving) / 100) / 10;
  if (big) { state.sums = path.join(dir, "sums.json"); writeFileSync(state.sums, await sums(ready.remoteRoot)); }
  const compared = async () => { for (let i = 0; i < 1_800; i++) { const [now] = await db.select().from(snapshots).where(eq(snapshots.id, saved.snapshotId)); const found = (now!.metadata?.beside as { compared?: unknown } | undefined)?.compared; if (found) return found; await new Promise(resolve => setTimeout(resolve, 1_000)); } return "none"; };
  const copy = path.join(dir, "copies", saved.snapshotId);
  if (!big && !existsSync(copy)) await fs.cp(ready.remoteRoot, copy, { recursive: true, filter: file => !file.endsWith(".paperclip-runtime") });
  const beside = row!.metadata?.beside as { byteSize: number; base: { snapshotId: string } } | undefined;
  say({ save: saved.snapshotId, form: row!.format.slice(-2), bytes: row!.byteSize, base: row!.baseSnapshotId, unchanged: "unchanged" in saved, folder: row!.metadata?.folder, ...(waited ? { waited } : {}), ...(beside ? { beside: { bytes: beside.byteSize, base: beside.base.snapshotId }, ...(process.env.PLAY_WAIT ? { compared: await compared() } : {}) } : {}),
    ...(big ? { startSeconds, startsSame: same, saveSeconds, writtenMB, timing: await timingOf(runId), maxMemoryMB: Math.round(process.resourceUsage().maxRSS / 1024) } : {}) });
}
if (command === "key") { const [row] = await db.select().from(snapshots).where(eq(snapshots.id, args[0]!)); say({ key: row!.objectKey }); }
