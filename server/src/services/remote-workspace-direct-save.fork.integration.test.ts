// test-budget:allow-standalone-db: direct saves need the real snapshot ledger and a store that checks signatures itself.
import { execFile } from "node:child_process";
import { createCipheriv, createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { deflateRawSync } from "node:zlib";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { activityLog, agents, closeRegisteredClients, companies, createDb, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots, heartbeatRuns, issues, workspaceOperations } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { startRealObjectStore, type OnTheWay, type StoreRequest } from "../__tests__/helpers/real-object-store.js";
import { logger } from "../middleware/logger.js";
import { presignS3Url } from "../storage/s3-presign.js";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageService } from "../storage/types.js";
import { resolveEnvironmentExecutionTarget } from "./environment-execution-target.js";
import { instanceSettingsService } from "./instance-settings.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { forgetDirectSaves, missedChanges } from "./remote-workspace-direct-save.js";
import { directSaveCheckService } from "./remote-workspace-save-check.js";
import { openSaveApart, WITHOUT_RIGHTS } from "./remote-workspace-save-opener.js";
import { restoreRemoteWorkspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { directSaveMark, enterDirectUpload, readSavedArchiveList, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive, type WorkspaceSnapshotRef } from "./remote-workspace-snapshot-storage.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";
import { createSavedWorkspaceArchiveOpener } from "./saved-workspace-archive.js";
import { localEncryptedProvider } from "../secrets/local-encrypted-provider.js";

const exec = promisify(execFile), BUCKET = "direct-test", MB = 1_000_000, DAY = 86_400_000;
const PLAIN = "paperclip.remote-workspace-archive.v1", COMPRESSED = "paperclip.remote-workspace-archive.v2";
const sha256 = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");
const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-c", "diff.autoRefreshIndex=false", "-C", cwd, ...args], { maxBuffer: 64 * MB, env: {
  PATH: process.env.PATH, HOME: cwd, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull, GIT_OPTIONAL_LOCKS: "0", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture",
  GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid" } })).stdout;

/** Every path below a folder with its type, mode, link target and content, without Paperclip's own runtime folder. */
async function tree(root: string, relative = ""): Promise<string[]> {
  const rows: string[] = [];
  for (const name of (await fs.readdir(path.join(root, relative))).sort()) {
    const next = relative ? `${relative}/${name}` : name, file = path.join(root, next), stat = await fs.lstat(file);
    if (next === ".paperclip-runtime") continue;
    const mode = (stat.mode & 0o777).toString(8);
    if (stat.isDirectory()) rows.push(`${next} directory ${mode}`, ...await tree(root, next));
    else if (stat.isSymbolicLink()) rows.push(`${next} link ${await fs.readlink(file)}`);
    else rows.push(`${next} file ${mode} ${sha256(await fs.readFile(file))}`);
  }
  return rows;
}
/** The same without Git's storage, which the capture writes anew in every kind of save. */
const work = (rows: string[]) => rows.filter(row => !row.startsWith(".git/"));

type Step = { step: "seal" | "send"; key: string; parts?: Array<{ number: number; url: string; headers: Record<string, string>; start: number; end: number }> };

describe.skipIf(process.platform !== "linux")("large folders go from the agent's computer into the store", () => {
  let store: Awaited<ReturnType<typeof startRealObjectStore>>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, directory: string, storage: StorageService;
  let ids: { company: string; agent: string; issue: string; environment: string };
  /** What the agent's computer was told on standard input, step by step, and everything else it was given. */
  let told: Step[] = [], commandLines: string[] = [], logged: string[] = [];
  /** How the agent's computer is at the moment. */
  let privateInput = true;
  let computer: { asleep: boolean; inputInFile?: boolean; offline?: "refused" | "silent"; beforeSend?: (step: Step) => Promise<void>; afterSend?: () => Promise<void>; afterSeal?: () => Promise<void> };

  const newStorage = () => createStorageService(createS3StorageProvider({ bucket: BUCKET, region: "us-east-1", endpoint: store.endpoint, forcePathStyle: true }));
  const directWay = (on: boolean, more: Record<string, string> = {}) => {
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE_COMPANIES", on ? ids.company : undefined);
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE_AGENTS", on ? ids.agent : undefined);
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE_PERSONAL", undefined); vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE_EXCLUDE_PROJECTS", undefined);
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE_ACCESS_KEY_ID", on ? store.putOnly.accessKeyId : undefined);
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE_SECRET_ACCESS_KEY", on ? store.putOnly.secretAccessKey : undefined);
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE_STORES", on ? store.name : undefined);
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE_MIN_BYTES", on ? String(MB) : undefined);
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE_PART_BYTES", undefined);
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE_MAX_BYTES", undefined);
    for (const [name, value] of Object.entries(more)) vi.stubEnv(`PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE_${name}`, value);
  };
  /** The instance setting that an operator turns without a restart. */
  const theSwitch = async (on: boolean) => { await instanceSettingsService(db).updateExperimental({ directWorkspaceSavesEnabled: on }); };
  beforeAll(async () => {
    store = await startRealObjectStore(BUCKET);
    vi.stubEnv("AWS_ACCESS_KEY_ID", store.credentials.accessKeyId);
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", store.credentials.secretAccessKey);
    vi.stubEnv("AWS_SESSION_TOKEN", undefined);
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "direct-save-")));
    database = await startEmbeddedPostgresTestDatabase("direct-save-");
    db = createDb(database.connectionString);
    vi.stubEnv("DATABASE_URL", database.connectionString);
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    for (const level of ["debug", "info", "warn", "error"] as const) vi.spyOn(logger, level).mockImplementation(((...args: unknown[]) => {
      logged.push(args.map(arg => arg instanceof Error ? String(arg.stack) : JSON.stringify(arg, (_key, value) => value instanceof Error ? `${value.stack} ${JSON.stringify(value)} ${value.cause}` : value)).join(" "));
    }) as never);
  }, 120_000);
  afterAll(async () => {
    if (database) await closeRegisteredClients(database.connectionString);
    await database?.cleanup();
    await store?.close();
    vi.unstubAllEnvs(); vi.restoreAllMocks();
    if (directory) { await exec("chmod", ["-R", "u+w", directory]); await fs.rm(directory, { recursive: true, force: true }); }
  });
  beforeEach(async () => {
    ids = { company: randomUUID(), agent: randomUUID(), issue: randomUUID(), environment: randomUUID() };
    await theSwitch(true);
    privateInput = true; told = []; commandLines = []; logged = []; computer = { asleep: false }; store.requests.length = 0; store.onUpload(() => "pass");
    forgetDirectSaves(db); storage = newStorage(); directWay(true);
    // The checker serves the whole server. What earlier tests left for it isn't this test's business.
    await db.execute(sql`update execution_workspace_snapshots set metadata = jsonb_set(metadata, '{directSave,check}', '{"state":"none"}') where metadata->'directSave'->'check'->>'state' = 'due'`);
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_COMPRESSION", undefined); vi.stubEnv("PAPERCLIP_RUNNER_NETWORK_ACCESS", undefined);
    await db.insert(companies).values({ id: ids.company, name: "TEST direct saves", issuePrefix: `D${ids.company.slice(0, 7)}` });
    await db.insert(agents).values({ id: ids.agent, companyId: ids.company, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: ids.environment, name: `sandbox-${ids.environment}`, driver: "sandbox", config: { provider: "daytona" } });
    await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Large work", status: "in_progress", assigneeAgentId: ids.agent });
  });

  /**
   * The agent's computer: the shipped programs run as real processes of their own. The steps of a direct save run with a
   * disk that takes nothing more (no file may grow by a byte), and offline in a network of their own without a way out: it
   * says so at once, or like many a firewall never says anything.
   */
  const SILENT = ["sh", "-c", "ip link add away type dummy && ip link set away up && ip addr add 10.9.9.1/24 dev away && ip route add 127.0.0.0/8 dev away && exec \"$@\"", "sh"];
  function commands(remoteCwd: string): CommandManagedRuntimeRunner {
    const awake = () => { if (computer.asleep) throw new Error("the agent's computer sleeps"); };
    const transfer: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => { awake(); return { operations: await Promise.all(operations.map(async operation => {
      let bytesTransferred = 0;
      for (const file of operation.files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true });
        if (file.kind === "file") bytesTransferred += (await fs.stat(file.targetPath)).size;
      }
      return { operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred };
    })) }; };
    return { syncIn: transfer, syncOut: transfer, execute: async input => {
      awake();
      const receipt = { pid: process.pid, startedAt: new Date().toISOString(), signal: null, timedOut: false };
      const step = input.stdin ? JSON.parse(input.stdin) as Step : null, args = input.args ?? [];
      commandLines.push(JSON.stringify([input.command, args, input.env]));
      if (step) { told.push(step); if (step.step === "send") await computer.beforeSend?.(step); }
      // Some providers hand over the input in a file that stays readable while the command runs.
      const inputFile = step && computer.inputInFile ? path.join(directory, `${randomUUID()}.stdin`) : null;
      if (inputFile) await fs.writeFile(inputFile, input.stdin!, { mode: 0o600 });
      const line = inputFile ? ["sh", "-c", 'input=$1; shift; exec "$@" < "$input"', "sh", inputFile, input.command, ...args] : !step ? [input.command, ...args] : ["prlimit", "--fsize=0", ...(computer.offline ? ["unshare", "-rn"] : []), ...(computer.offline === "silent" ? SILENT : []), input.command, ...args];
      try {
        const running = exec(line[0]!, line.slice(1), { cwd: input.cwd ?? remoteCwd, timeout: input.timeoutMs,
          env: { PATH: process.env.PATH, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env }, maxBuffer: 4 * 1024 * 1024 });
        running.child.stdin?.on("error", () => undefined).end(input.stdin ?? "");
        const { stdout, stderr } = await running;
        if (step?.step === "send") await computer.afterSend?.();
        if (step?.step === "seal") await computer.afterSeal?.();
        return { ...receipt, stdout, stderr, exitCode: 0 };
      } catch (error) {
        const { code, stdout, stderr } = error as { code?: number; stdout?: string; stderr?: string };
        return { ...receipt, exitCode: typeof code === "number" ? code : 1, stdout: stdout ?? "", stderr: stderr ?? "" };
      }
    } };
  }

  /** The next run on the workspace, in a new sandbox. */
  async function nextRun(existingWorkspaceId: string | null = null, context: Record<string, unknown> | null = null) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: ids.company, agentId: ids.agent, nativeIssueId: ids.issue, runtimeMode: "native", status: "running",
      ...(context ? { contextSnapshot: context } : {}) });
    const [row] = await db.insert(environmentLeases).values({ companyId: ids.company, environmentId: ids.environment, heartbeatRunId: runId,
      issueId: ids.issue, provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const remoteCwd = await fs.mkdtemp(path.join(directory, "sandbox-")), lease = row as EnvironmentLease;
    const target = { kind: "remote", transport: "sandbox", remoteCwd, runner: commands(remoteCwd), providerKey: "boat", privateCommandInput: privateInput, leaseId: lease.id,
      timeoutMs: 120_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
    const reserved = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId, agentId: ids.agent,
      environmentId: ids.environment, projectId: null, projectWorkspaceId: null, existingWorkspaceId, source: { kind: "empty" } });
    const prepared = await prepareRemoteWorkspace({ db, storage, workspace: reserved, runId, lease, target });
    /** The save at the ordinary end of the run, by this or another server. */
    const save = async (options: { storage?: StorageService; assertOwned?: () => Promise<void>; boundary?: string } = {}) => {
      await appendHeartbeatRunEvent(db, { companyId: ids.company, agentId: ids.agent, runId, eventType: "turn.started", message: "Turn started." });
      const saved = await saveRemoteWorkspace({ db, storage: options.storage ?? storage, workspace: prepared.workspace, runId, lease: prepared.lease, target,
        assertOwned: options.assertOwned ?? (async () => undefined), ...(options.boundary ? { boundary: options.boundary } : { ordinaryRunEnd: true }) });
      return snapshot(saved.snapshotId);
    };
    /** The sandbox is gone: from here on there is only the save. */
    const end = async () => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await setAuthority(reserved.id, { location: null });
      await exec("chmod", ["-R", "u+w", remoteCwd]); await fs.rm(remoteCwd, { recursive: true, force: true });
    };
    return { runId, workspaceId: reserved.id, root: prepared.remoteRoot, save, end };
  }
  async function setAuthority(workspaceId: string, change: Record<string, unknown>) {
    const [current] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
    await db.update(executionWorkspaces).set({ metadata: { ...current!.metadata, remoteWorkspace: { ...readRemoteWorkspaceAuthority(current!.metadata)!, ...change } } })
      .where(eq(executionWorkspaces.id, workspaceId));
  }
  const snapshot = async (id: string) => (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, id)))[0]!;
  const current = async (workspaceId: string) => readRemoteWorkspaceAuthority((await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId)))[0]!.metadata)!.snapshotId;
  const waitingRow = async (workspaceId: string) => (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.executionWorkspaceId, workspaceId))
    .orderBy(sql`${executionWorkspaceSnapshots.generation} desc`).limit(1))[0]!;
  const reference = async (row: typeof executionWorkspaceSnapshots.$inferSelect) =>
    (await getWorkspaceSnapshot(db, { companyId: row.companyId, workspaceId: row.executionWorkspaceId, snapshotId: row.id }))!;
  /** Opens a save with the readers that the server has had all along, and returns the whole folder. */
  async function restored(row: typeof executionWorkspaceSnapshots.$inferSelect) {
    const archivePath = path.join(directory, `${randomUUID()}.pcws`), targetDir = path.join(directory, randomUUID());
    await loadWorkspaceSnapshotArchive({ storage, targetPath: archivePath, bypassCache: true, reference: await reference(row) });
    await restoreRemoteWorkspaceArchive({ archivePath, targetDir, expectedManifestDigest: row.manifestDigest! });
    return targetDir;
  }
  const isDirect = (row: typeof executionWorkspaceSnapshots.$inferSelect) => directSaveMark(row) !== null;
  /** Bytes of files that went through the server into the store, and those that the agent's computer sent. */
  const carried = (who: "server" | "computer") => store.requests.filter((request: StoreRequest) => request.method === "PUT" && request.signedInAddress === (who === "computer"))
    .reduce((sum, request) => sum + request.bytes, 0);

  /** A repository with unpushed, staged, unstaged and stashed work, and other files of every kind beside it: some megabytes. */
  async function largeFolder(root: string, megabytes = 4) {
    await git(root, "init", "--quiet", "--initial-branch=main");
    await fs.writeFile(path.join(root, "code.txt"), "first\n".repeat(400));
    await fs.mkdir(path.join(root, "docs/empty"), { recursive: true });
    await fs.writeFile(path.join(root, "docs/tool.sh"), "#!/bin/sh\necho saved\n", { mode: 0o755 });
    await git(root, "add", "."); await git(root, "commit", "--quiet", "-m", "First");
    await fs.writeFile(path.join(root, "code.txt"), "stashed\n"); await git(root, "stash");
    await fs.writeFile(path.join(root, "code.txt"), "staged\n"); await git(root, "add", "code.txt"); await fs.writeFile(path.join(root, "code.txt"), "unstaged\n");
    await fs.writeFile(path.join(root, "large.bin"), randomBytes(megabytes * MB));
    await fs.writeFile(path.join(root, "large.log"), "a line of a large log\n".repeat(60_000));
    await fs.writeFile(path.join(root, "empty.txt"), ""); await fs.symlink("../code.txt", path.join(root, "docs/link"));
  }
  const gitState = (root: string) => Promise.all([["for-each-ref"], ["status", "--porcelain=v2", "--branch"], ["show", "refs/stash"], ["log", "--all", "--format=%H %s"],
    ["diff"], ["diff", "--cached"]].map(args => git(root, ...args)));
  const cleanUp = (at: Date) => remoteWorkspaceSnapshotRetentionService(db, { storage, mode: "on", now: () => at }).tick();
  const checker = (at: () => Date = () => new Date()) => directSaveCheckService(db, { storage, now: at });
  const put = (url: string, headers: Record<string, string>, body: Buffer, method = "PUT") => new Promise<number>(done => {
    const request = http.request(url, { method, headers: { ...headers, ...(body.length ? { expect: "100-continue" } : {}) }, agent: false }, answer => {
      answer.resume(); answer.on("end", () => done(answer.statusCode!)); });
    request.on("error", () => done(0));
    if (body.length) { request.flushHeaders(); request.once("continue", () => request.end(body)); } else request.end();
  });

  it.each([["in one piece", {}, PLAIN], ["in parts", { PART_BYTES: String(5 * 1024 * 1024) }, PLAIN], ["in parts, compressed", { PART_BYTES: String(5 * 1024 * 1024) }, COMPRESSED]] as const)(
    "saves a large folder %s without carrying it, and every reader opens it", async (_name, settings, format) => {
      directWay(true, settings);
      const first = await nextRun();
      await largeFolder(first.root, 70);
      if (format === COMPRESSED) vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_COMPRESSION", "on");
      const before = await tree(first.root), state = await gitState(first.root), saved = await first.save();
      expect(saved).toMatchObject({ status: "committed", format });
      expect(isDirect(saved)).toBe(true);
      expect(await current(first.workspaceId)).toBe(saved.id);
      // The server sent nothing but the folder's small first version, before the turn.
      expect(carried("server")).toBeLessThan(MB);
      expect(carried("computer")).toBe(saved.byteSize);
      const sends = told.filter(step => step.step === "send");
      expect(sends.map(step => step.parts!.length)).toEqual(["PART_BYTES" in settings ? Math.ceil(saved.byteSize! / (5 * 1024 * 1024)) : 1]);

      const folder = await restored(saved);
      expect(work(await tree(folder))).toEqual(work(before));
      expect(await gitState(folder)).toEqual(state);
      // The Files page reads single pieces.
      const opened = await createSavedWorkspaceArchiveOpener(db, storage)({ companyId: ids.company, workspaceId: first.workspaceId, snapshotId: saved.id });
      const entry = opened.entry("large.log")!, pieces: Buffer[] = [];
      for await (const piece of await opened.read(entry, 0, entry.size)) pieces.push(Buffer.from(piece as Buffer));
      opened.close();
      expect(sha256(Buffer.concat(pieces))).toBe(entry.sha256);

      // Switched off, the next run starts from this save, changes a file and saves it the ordinary way.
      await first.end(); directWay(false); store.requests.length = 0;
      const second = await nextRun(first.workspaceId);
      expect(work(await tree(second.root))).toEqual(work(before));
      expect(await gitState(second.root)).toEqual(state);
      await fs.writeFile(path.join(second.root, "code.txt"), "the next turn\n");
      const next = await second.save();
      expect(next.status).toBe("committed"); expect(isDirect(next)).toBe(false);
      expect(carried("computer")).toBe(0); expect(carried("server")).toBeGreaterThan(next.byteSize! - 1);
    }, 180_000);

  it("keeps the ordinary way unless everything is named, private and switched on", async () => {
    const other = `${randomUUID()}`;
    const cases: Array<{ off?: true; settings?: Record<string, string>; input?: "readable"; switch?: "off"; task?: Partial<typeof issues.$inferInsert> }> = [
      { off: true }, { settings: { COMPANIES: other } }, { settings: { STORES: "another.example/direct-test" } }, { settings: { MIN_BYTES: String(100 * MB) } }, { settings: { MAX_BYTES: String(4 * MB) } },
      { settings: { AGENTS: other } }, { settings: { AGENTS: "" } }, { settings: { ACCESS_KEY_ID: "", SECRET_ACCESS_KEY: "" } }, { input: "readable" }, { switch: "off" },
      { task: { visibility: "private" } }, { task: { conversationAgentId: ids.agent, conversationUserId: "a person", conversationState: "active" } }];
    for (const one of cases) {
      directWay(!one.off, one.settings); await theSwitch(one.switch !== "off");
      privateInput = one.input !== "readable";
      if (one.task) await db.update(issues).set(one.task).where(eq(issues.id, ids.issue));
      const run = await nextRun();
      await largeFolder(run.root);
      const saved = await run.save();
      expect(saved.status).toBe("committed"); expect(isDirect(saved)).toBe(false);
      expect(told, JSON.stringify(one)).toEqual([]); expect(carried("computer")).toBe(0);
      await run.end();
      ids.issue = randomUUID();
      await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Large work", status: "in_progress", assigneeAgentId: ids.agent });
    }
  }, 180_000);

  it("takes the input for private only if the stored environment says exactly so", async () => {
    const answer = async (config: Record<string, unknown>, preResolved = false) => {
      const environment = { id: ids.environment, driver: "sandbox", config } as never;
      const target = await resolveEnvironmentExecutionTarget({ db, companyId: ids.company, adapterType: "paperclip_runner", environment, leaseId: null, leaseMetadata: {}, lease: null,
        ...(preResolved ? { preResolvedSandboxConfig: { provider: String(config.provider), reuseLease: true } as never } : {}) } as never);
      return (target as { privateCommandInput?: boolean }).privateCommandInput;
    };
    expect(await answer({ provider: "boat", inlineCommandInputs: true })).toBe(true);
    expect(await answer({ provider: "boat", inlineCommandInputs: true }, true)).toBe(true);
    for (const config of [{ provider: "boat" }, { provider: "boat", inlineCommandInputs: false }, { provider: "boat", inlineCommandInputs: "true" },
      { provider: "novita", inlineCommandInputs: true }]) expect(await answer(config), JSON.stringify(config)).toBe(false);
  });

  it("keeps the ordinary way for an agent without a way to the internet", async () => {
    for (const shut of ["run", "agent", "server"] as const) {
      await db.update(agents).set({ permissions: shut === "agent" ? { trustPreset: "low_trust_review" } : {} }).where(eq(agents.id, ids.agent));
      vi.stubEnv("PAPERCLIP_RUNNER_NETWORK_ACCESS", shut === "server" ? "disabled" : undefined);
      const run = await nextRun(null, shut === "run" ? { executionPolicy: { trustPreset: "low_trust_review" } } : null);
      await largeFolder(run.root);
      const saved = await run.save();
      expect(saved.status, shut).toBe("committed"); expect(isDirect(saved), shut).toBe(false); expect(told, shut).toEqual([]);
      await run.end();
      ids.issue = randomUUID();
      await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Large work", status: "in_progress", assigneeAgentId: ids.agent });
    }
  }, 180_000);

  it("gives a permission for one object, one length, one content and a short time, and the store refuses everything else", async () => {
    directWay(true, { PART_BYTES: String(5 * 1024 * 1024) });
    const run = await nextRun();
    await largeFolder(run.root, 8);
    const saved = await run.save(), key = saved.objectKey!, send = told.find(step => step.step === "send")!;
    const part = send.parts![0]!, body = Buffer.alloc(part.end - part.start);
    const file = await storage.getObject(ids.company, key);
    let filled = 0; for await (const piece of file.stream) filled += (piece as Buffer).copy(body, filled);
    const address = new URL(part.url), aside = (change: (url: URL) => void) => { const url = new URL(part.url); change(url); return url.toString(); };
    expect(address.searchParams.get("X-Amz-Expires")).toBe("300");
    expect(address.searchParams.get("X-Amz-SignedHeaders")).toBe("content-length;content-md5;content-type;host");
    expect(address.pathname.split("/")[2]).toBe(ids.company);

    // A single object's permission, still good: first everything that it isn't for, then the one thing it is for.
    const name = `${ids.company}/workspace-snapshots/${run.workspaceId}/${saved.id}/${randomUUID()}.pcws`, content = randomBytes(2 * MB);
    const md5 = createHash("md5").update(content).digest("base64");
    const permission = await storage.presignPutObject!(ids.company, name, { expiresInSeconds: 300, contentType: "application/octet-stream", contentLength: content.length, contentMd5: md5 });
    const elsewhere = new URL(permission.url); elsewhere.pathname = elsewhere.pathname.replace(ids.company, randomUUID());
    const changed = Buffer.from(content); changed[1_000_000]! ^= 1;
    const shorter = content.subarray(0, content.length - 1);
    // This store can hang up on a body that it refuses, before its answer has been read: that's no answer, 0.
    const refused = async (answer: Promise<number>) => { expect([0, 400, 403]).toContain(await answer); expect((await storage.headObject(ids.company, name)).exists).toBe(false); };
    await refused(put(elsewhere.toString(), permission.headers, content));
    expect((await store.objects()).some(object => object.includes(elsewhere.pathname.split("/")[2]!))).toBe(false);
    await refused(put(permission.url, permission.headers, changed));
    await refused(put(permission.url, { ...permission.headers, "content-md5": createHash("md5").update(changed).digest("base64") }, changed));
    await refused(put(permission.url, { ...permission.headers, "content-length": String(shorter.length), "content-md5": createHash("md5").update(shorter).digest("base64") }, shorter));
    expect(await put(permission.url, {}, Buffer.alloc(0), "GET")).toBe(403);
    expect(await put(permission.url, {}, Buffer.alloc(0), "DELETE")).toBe(403);
    // A part's permission is for that part of that upload only, and not for a whole object.
    for (const change of [(url: URL) => url.searchParams.set("partNumber", "2"), (url: URL) => url.searchParams.set("uploadId", randomUUID()),
      (url: URL) => { url.searchParams.delete("partNumber"); url.searchParams.delete("uploadId"); }]) expect([0, 403]).toContain(await put(aside(change), part.headers, body));
    const late = await storage.presignPutObject!(ids.company, name, { expiresInSeconds: 1, contentType: "application/octet-stream", contentLength: content.length, contentMd5: md5 });
    await new Promise(done => setTimeout(done, 2_500));
    await refused(put(late.url, late.headers, content));
    // After all that, the one thing it is for.
    expect(await put(permission.url, permission.headers, content)).toBe(200);
    expect(await storage.headObject(ids.company, name)).toMatchObject({ exists: true, contentLength: content.length });
  }, 120_000);

  it("sends many parts in several goes, each small enough for the provider's private input", async () => {
    directWay(true, { PART_BYTES: String(5 * 1024 * 1024) });
    const run = await nextRun();
    await largeFolder(run.root, 160);
    const before = await tree(run.root), saved = await run.save(), sends = told.filter(step => step.step === "send");
    expect(isDirect(saved)).toBe(true); expect(saved.byteSize!).toBeGreaterThan(155 * MB);
    expect(sends.length).toBeGreaterThan(1);
    // What the provider packs: its field holds the input in base64 and has to stay under 30,000 bytes.
    for (const step of sends) expect(Buffer.byteLength(JSON.stringify(step)) * 4 / 3).toBeLessThan(29_000);
    // No part is sent twice, and none is missing.
    expect(sends.flatMap(step => step.parts!.map(part => part.number))).toEqual(Array.from({ length: Math.ceil(saved.byteSize! / (5 * 1024 * 1024)) }, (_, index) => index + 1));
    expect(carried("computer")).toBe(saved.byteSize);
    expect(work(await tree(await restored(saved)))).toEqual(work(before));
  }, 180_000);

  it("signs with a key that could do nothing else, even if the store let a permission slip", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    const saved = await run.save(), send = told.find(step => step.step === "send")!;
    expect(isDirect(saved)).toBe(true);
    expect(new URL(send.parts![0]!.url).searchParams.get("X-Amz-Credential")!.split("/")[0]).toBe(store.putOnly.accessKeyId);
    // Permissions that the server would never make, signed with that key: each is refused for want of the right.
    const own = createS3StorageProvider({ bucket: BUCKET, region: "us-east-1", endpoint: store.endpoint, forcePathStyle: true });
    const content = Buffer.from("made-up content\n"), shape = { expiresInSeconds: 300, contentType: "application/octet-stream", contentLength: content.length,
      contentMd5: createHash("md5").update(content).digest("base64") };
    const at = (objectKey: string) => own.presignPutObject!({ ...shape, objectKey, signWith: store.putOnly });
    const inside = await at(`${ids.company}/workspace-snapshots/trial.pcws`), outside = await at(`${ids.company}/assets/trial.pcws`);
    expect(await put(inside.url, inside.headers, content)).toBe(200);
    expect([0, 403]).toContain(await put(outside.url, outside.headers, content));
    expect((await own.headObject({ objectKey: `${ids.company}/assets/trial.pcws` })).exists).toBe(false);
    for (const method of ["GET", "DELETE"] as const) {
      const url = presignS3Url({ method: method as "GET", bucket: BUCKET, region: "us-east-1", key: saved.objectKey!, endpoint: store.endpoint, forcePathStyle: true,
        credentials: store.putOnly, expiresInSeconds: 300 }).url;
      expect(await put(url, {}, Buffer.alloc(0), method)).toBe(403);
    }
    // The server's own key doesn't count as one.
    await expect(own.presignPutObject!({ ...shape, objectKey: `${ids.company}/workspace-snapshots/trial.pcws`, signWith: store.credentials })).rejects.toThrow("s3_presign_key_not_separate");
  }, 120_000);

  it("seals and sends nothing when the input turns out to lie in a readable file", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    computer.inputInFile = true;
    const saved = await run.save();
    expect(saved.status).toBe("committed"); expect(isDirect(saved)).toBe(false); expect(carried("computer")).toBe(0);
    expect(told.map(step => step.step)).toEqual(["seal"]);
    expect((await fs.readdir(directory)).filter(name => name.endsWith(".stdin"))).toEqual([]);
    expect(logged.filter(line => line.includes("direct_save_input_not_private") && line.includes('"page":true'))).toHaveLength(1);
  }, 120_000);

  it("brings back the ordinary way with one switch, also in the middle of a save, and counts both ways", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    expect(isDirect(await run.save({ boundary: "on" }))).toBe(true);
    // Off after the seal and before the permission: no permission is given any more.
    await fs.writeFile(path.join(run.root, "code.txt"), "one more turn\n");
    told = []; store.requests.length = 0;
    computer.afterSeal = () => theSwitch(false);
    const during = await run.save({ boundary: "during" });
    expect(during.status).toBe("committed"); expect(isDirect(during)).toBe(false);
    expect(told.map(step => step.step)).toEqual(["seal"]); expect(carried("computer")).toBe(0);
    // And from then on nothing begins. What was saved directly before stays readable.
    await fs.writeFile(path.join(run.root, "code.txt"), "and another\n");
    told = [];
    expect(isDirect(await run.save())).toBe(false); expect(told).toEqual([]);

    // The query of the page for operators.
    const page = await fs.readFile(new URL("../../../doc/workspace-storage.md", import.meta.url), "utf8");
    const query = /```sql\n(-- Direct saves of the last 24 hours[\s\S]*?)```/.exec(page)![1]!.replaceAll(":'company'", `'${ids.company}'`);
    expect([...await db.execute(sql.raw(query))]).toEqual([{ sent: 1, refused_by_the_store: 0, ordinary_way_after_all: 1 }]);
  }, 120_000);

  it("gives a turn that lost its folder no permission, and what it still sends counts for nothing", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    const good = await run.save({ boundary: "earlier" });
    await fs.writeFile(path.join(run.root, "code.txt"), "after the takeover\n");

    // Lost before the permission: the seal is made, and that's all.
    told = []; store.requests.length = 0;
    const epoch = readRemoteWorkspaceAuthority((await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, run.workspaceId)))[0]!.metadata)!.epoch;
    let checks = 0;
    const lost = async () => { if (++checks === 2) await setAuthority(run.workspaceId, { epoch: epoch + 1 }); };
    await expect(run.save({ assertOwned: lost })).rejects.toThrow("remote_workspace_publication_fenced");
    expect(told.map(step => step.step)).toEqual(["seal"]); expect(carried("computer")).toBe(0);
    expect(await current(run.workspaceId)).toBe(good.id);

    // Lost after the permission: the file arrives under a name that nothing points to.
    await setAuthority(run.workspaceId, { epoch });
    computer.beforeSend = async () => { await setAuthority(run.workspaceId, { epoch: epoch + 1 }); };
    await expect(run.save()).rejects.toThrow("remote_workspace_publication_fenced");
    expect(carried("computer")).toBeGreaterThan(4 * MB);
    expect(await current(run.workspaceId)).toBe(good.id);
    expect((await snapshot(good.id)).status).toBe("committed");
  }, 120_000);

  it.each([["cut off half-way", "cut"], ["changed on the way", "flip"]] as const)("counts nothing that was %s: once more, then the ordinary way", async (_name, way) => {
    const run = await nextRun();
    await largeFolder(run.root);
    const before = await tree(run.root);
    let damaged = 0;
    // The first upload fails, the second arrives.
    store.onUpload(() => damaged++ === 0 ? way : "pass");
    const second = await run.save({ boundary: "earlier" });
    expect(damaged).toBe(2); expect(isDirect(second)).toBe(true);
    expect(work(await tree(await restored(second)))).toEqual(work(before));

    // Every upload fails: the server carries the folder, and the save is as good as any.
    await fs.writeFile(path.join(run.root, "code.txt"), "one more turn\n");
    damaged = 0; store.onUpload(() => { damaged++; return way; }); store.requests.length = 0;
    const ordinary = await run.save();
    expect(damaged).toBe(2); expect(isDirect(ordinary)).toBe(false); expect(ordinary.status).toBe("committed");
    expect(carried("server")).toBeGreaterThan(ordinary.byteSize! - 1);
    expect(work(await tree(await restored(ordinary)))).toEqual(work(await tree(run.root)));
    expect(logged.join("\n")).toContain("direct_save_fallback");
  }, 120_000);

  it.each(["refused", "silent"] as const)("goes the ordinary way when the computer can't reach the store (%s), and doesn't ask again at once", async offline => {
    const run = await nextRun();
    await largeFolder(run.root);
    computer.offline = offline;
    const began = Date.now(), saved = await run.save({ boundary: "earlier" });
    expect(Date.now() - began).toBeLessThan(25_000);
    expect(saved.status).toBe("committed"); expect(isDirect(saved)).toBe(false);
    expect(told.map(step => step.step)).toEqual(["seal", "send"]);
    await fs.writeFile(path.join(run.root, "code.txt"), "one more turn\n");
    expect(isDirect(await run.save())).toBe(false);
    expect(told.map(step => step.step)).toEqual(["seal", "send"]);
  }, 120_000);

  it("goes the ordinary way when nothing can be signed", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    const unsigned: StorageService = { ...storage, presignPutObject: async () => { throw new Error("no credentials"); } };
    const saved = await run.save({ storage: unsigned });
    expect(saved.status).toBe("committed"); expect(isDirect(saved)).toBe(false); expect(carried("computer")).toBe(0);
  }, 120_000);

  it("doesn't ask a computer twice that gives no answer", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    computer.beforeSend = async () => { throw new Error("the provider lost the command"); };
    const saved = await run.save();
    expect(saved.status).toBe("committed"); expect(isDirect(saved)).toBe(false);
    expect(told.map(step => step.step)).toEqual(["seal", "send"]);
  }, 120_000);

  it("counts one entry for two servers that work on the same save", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    // The other server enters it in the moment before this one asks the store.
    let other: Awaited<ReturnType<typeof enterDirectUpload>> = null;
    computer.afterSend = async () => { const row = await waitingRow(run.workspaceId);
      other = await enterDirectUpload({ db, storage: newStorage(), companyId: ids.company, workspaceId: run.workspaceId, snapshotId: row.id }); };
    const saved = await run.save();
    expect(other!.saved.objectKey).toBe(saved.objectKey);
    expect(saved.status).toBe("committed"); expect(isDirect(saved)).toBe(true); expect(carried("server")).toBeLessThan(MB);
    expect(told.map(step => step.step)).toEqual(["seal", "send"]);
  }, 120_000);

  it("waits for a store that is down instead of carrying the folder to the same closed door", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    store.requests.length = 0;
    computer.beforeSend = async () => { computer.beforeSend = undefined; await store.stop(); setTimeout(() => void store.start(), 3_000); };
    const saved = await run.save();
    expect(saved.status).toBe("committed"); expect(isDirect(saved)).toBe(true);
    expect(told.map(step => step.step)).toEqual(["seal", "send", "send"]);
    expect(carried("server")).toBe(0);
  }, 120_000);

  it.each([["in one piece", {}], ["in parts", { PART_BYTES: String(5 * 1024 * 1024) }]] as const)(
    "another server enters a save that was sent %s before the first server fell, while the computer sleeps", async (_name, settings) => {
      directWay(true, settings);
      const run = await nextRun();
      await largeFolder(run.root, 8);
      const before = await tree(run.root);
      // The first server never gets beyond the upload: whatever it asks from then on has no answer, as if it were gone.
      let sent = () => undefined as void;
      const uploaded = new Promise<void>(done => { sent = done; });
      computer.afterSend = async () => { sent(); await new Promise(() => undefined); };
      void run.save().catch(() => undefined);
      await uploaded;
      expect(await waitingRow(run.workspaceId)).toMatchObject({ status: "pending", objectKey: null });

      // In the meantime the computer went to sleep. Nothing may need it.
      computer = { asleep: true }; told = []; store.requests.length = 0; forgetDirectSaves(db);
      const entered = await run.save({ storage: newStorage() });
      expect(entered.status).toBe("committed"); expect(isDirect(entered)).toBe(true); expect(await current(run.workspaceId)).toBe(entered.id);
      expect(told).toEqual([]); expect(carried("computer") + carried("server")).toBe(0);
      expect(work(await tree(await restored(entered)))).toEqual(work(before));
    }, 120_000);

  it("a server that finds only half an upload starts anew, and the clean-up takes the rest away", async () => {
    directWay(true, { PART_BYTES: String(5 * 1024 * 1024) });
    const run = await nextRun();
    await largeFolder(run.root, 8);
    const first = await run.save({ boundary: "earlier" });
    await fs.writeFile(path.join(run.root, "code.txt"), "one more turn\n");
    // The first server and its computer stop after one of the two parts.
    let stopped = () => undefined as void, puts = 0;
    const half = new Promise<void>(done => { stopped = done; });
    store.onUpload(() => { if (++puts < 2) return "pass"; stopped(); return new Promise<OnTheWay>(() => undefined); });
    void run.save().catch(() => undefined);
    await half;
    store.onUpload(() => "pass");
    const abandoned = (await waitingRow(run.workspaceId)).metadata!.uploads as Array<{ objectKey: string }>;
    const saved = await run.save({ storage: newStorage() });
    expect(saved.status).toBe("committed"); expect(isDirect(saved)).toBe(true); expect(saved.objectKey).not.toBe(abandoned[0]!.objectKey);
    expect(await storage.abortIncompleteUploads!(ids.company, abandoned[0]!.objectKey)).toBe(0);
    expect((await storage.headObject(ids.company, abandoned[0]!.objectKey)).exists).toBe(false);
    expect((await snapshot(first.id)).status).toBe("superseded");
  }, 120_000);

  it("leaves neither key nor permission in any log, row, file or command line, whether the upload works or fails", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    const processes: string[] = [];
    const look = async () => { for (const pid of (await fs.readdir("/proc")).filter(name => /^\d+$/.test(name)))
      processes.push(await fs.readFile(`/proc/${pid}/cmdline`, "utf8").catch(() => ""), pid === String(process.pid) ? "" : await fs.readFile(`/proc/${pid}/environ`, "utf8").catch(() => "")); };
    store.onUpload(async (): Promise<OnTheWay> => { await look(); return "pass"; });
    await run.save({ boundary: "works" });
    await fs.writeFile(path.join(run.root, "code.txt"), "one more turn\n");
    // Once refused by the store, once cut: both failures have a text of their own.
    let failures = 0;
    store.onUpload(async (): Promise<OnTheWay> => { await look(); return failures++ ? "cut" : "flip"; });
    await run.save();
    expect(failures).toBe(2);

    const secrets = told.flatMap(step => [step.key, Buffer.from(step.key, "base64").toString("hex"),
      ...(step.parts ?? []).flatMap(part => [part.url, new URL(part.url).searchParams.get("X-Amz-Signature")!])]);
    expect(told.filter(step => step.step === "send")).toHaveLength(3); expect(secrets.length).toBeGreaterThan(12);
    const tables = await db.execute<{ name: string }>(sql`select table_name as name from information_schema.tables where table_schema = 'public' and table_type = 'BASE TABLE'`);
    const rows = (await Promise.all([...tables].map(async ({ name }) => JSON.stringify([...await db.execute(sql.raw(`select t::text from "${name}" t`))])))).join("\n");
    const files = (await exec("grep", ["-rlaF", ...secrets.flatMap(secret => ["-e", secret]), run.root, directory, path.join(os.tmpdir(), "paperclip-boat-env")])
      .catch((error: { stdout?: string }) => ({ stdout: error.stdout ?? "" }))).stdout;
    expect(rows).toContain(run.workspaceId); expect(logged.join("\n")).toContain("direct_save_fallback"); expect(processes.join("")).toContain("sealedBytes");
    for (const secret of secrets) for (const [place, text] of Object.entries({ rows, logged: logged.join("\n"), commandLines: commandLines.join("\n"), processes: processes.join("\n") })) {
      expect(text.includes(secret), place).toBe(false);
    }
    expect(files).toBe("");
    for (const place of [rows, logged.join("\n"), commandLines.join("\n")]) expect(place).not.toContain("X-Amz-Signature=");
  }, 120_000);

  it("opens the first save of a company, every save on a program's first day, and then one in twenty", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    const due: boolean[] = [];
    const again = async (turn: number) => {
      await fs.writeFile(path.join(run.root, "code.txt"), `turn ${turn}\n`);
      const saved = await run.save({ boundary: `turn-${turn}` });
      due.push(directSaveMark(saved)!.check.state === "due"); return saved;
    };
    const first = await again(0); await again(1);
    expect(due).toEqual([true, true]);
    const checking = checker();
    checking.announced(new Set([`snapshot:${first.id}`]));
    expect(await checking.tick()).toEqual({ opened: 2, failed: 0, unknown: 0 });
    expect(directSaveMark(await snapshot(first.id))!.check).toMatchObject({ state: "opened" });

    // The same program a day later.
    await db.execute(sql`update execution_workspace_snapshots set created_at = now() - interval '25 hours' where id = ${first.id}::uuid`);
    forgetDirectSaves(db); due.length = 0;
    for (let turn = 2; turn < 62; turn++) await again(turn);
    const opened = due.filter(Boolean).length;
    // One in twenty of 60: fewer than 1 in 100,000 such rows have more than 14.
    expect(opened).toBeLessThan(15); expect(due).toContain(false);

    // Another program: every save again.
    await db.execute(sql`update execution_workspace_snapshots set metadata = jsonb_set(metadata, '{directSave,packer}', '"an older program"') where metadata ? 'directSave'`);
    forgetDirectSaves(db); due.length = 0;
    await again(62); await again(63);
    expect(due).toEqual([true, true]);
  }, 300_000);

  /** A save as a program with a fault, or a hostile one, would send it: sealed well, entered as opened by nobody, with this archive inside. */
  async function badSave(row: typeof executionWorkspaceSnapshots.$inferSelect, archive: Buffer, change: { manifest?: string; sealed?: (bytes: Buffer) => Buffer } = {}) {
    const key = randomBytes(32), iv = randomBytes(12), magic = Buffer.from("PCWSE1\n");
    const cipher = createCipheriv("aes-256-gcm", key, iv);
    cipher.setAAD(Buffer.from(JSON.stringify(["paperclip.workspace-snapshot.v1", row.companyId, row.executionWorkspaceId, row.id, row.generation])));
    const whole = Buffer.concat([magic, iv, cipher.update(archive), cipher.final(), cipher.getAuthTag()]), bytes = change.sealed?.(Buffer.from(whole)) ?? whole;
    const { material } = await localEncryptedProvider.createVersion({ value: JSON.stringify({ schema: "paperclip.workspace-snapshot-key.v1", id: row.id, companyId: row.companyId,
      workspaceId: row.executionWorkspaceId, generation: row.generation, dataKey: key.toString("base64"), plaintextSha256: sha256(archive), plaintextBytes: archive.length }) });
    const objectKey = `${row.companyId}/workspace-snapshots/${row.executionWorkspaceId}/${row.id}/${randomUUID()}.pcws`;
    await storage.putFile({ companyId: row.companyId, namespace: "workspace-snapshots", objectKey, originalFilename: null, contentType: "application/octet-stream", body: bytes });
    const manifestDigest = change.manifest ?? sha256(archive.subarray(10, 10 + archive.readUInt32BE(6))), compressed = archive.subarray(0, 6).toString() === "PCWS2\n";
    await db.update(executionWorkspaceSnapshots).set({ objectKey, sha256: sha256(bytes), byteSize: bytes.length, key: material, manifestDigest, format: compressed ? COMPRESSED : PLAIN,
      metadata: { ...row.metadata, directSave: { ...directSaveMark(row)!, check: { state: "due" } } } }).where(eq(executionWorkspaceSnapshots.id, row.id));
    return reference(await snapshot(row.id));
  }
  const pack = (entries: Array<Record<string, unknown>>, bodies: Buffer[] = [], table?: Buffer, write: (list: unknown) => string = JSON.stringify) => {
    const list = Buffer.from(write({ schema: PLAIN, exclusionPolicy: "paperclip.remote-workspace-exclusions.v1", excluded: [], entries })), size = Buffer.alloc(4);
    size.writeUInt32BE(list.length);
    return Buffer.concat([Buffer.from(table ? "PCWS2\n" : "PCWS1\n"), size, list, ...(table ? [table] : []), ...bodies]);
  };
  const fileEntry = (name: string, body: Buffer, change: Record<string, unknown> = {}) => ({ path: name, type: "file", mode: 0o644, size: body.length, sha256: sha256(body), ...change });
  /** The row of stored files behind the list of a compressed archive. */
  const table = (total: number, rows: Array<[number, number]>) => { const bytes = Buffer.alloc(8 + 7 * rows.length); bytes.writeBigUInt64BE(BigInt(total));
    rows.forEach(([deflated, length], index) => { bytes[8 + 7 * index] = deflated; bytes.writeUIntBE(length, 9 + 7 * index, 6); }); return bytes; };

  /** Whether the server's own restore takes this save. */
  const restores = async (reference: WorkspaceSnapshotRef) => {
    const archivePath = path.join(directory, `${randomUUID()}.pcws`), targetDir = path.join(directory, randomUUID());
    try {
      await loadWorkspaceSnapshotArchive({ storage, targetPath: archivePath, bypassCache: true, reference });
      await restoreRemoteWorkspaceArchive({ archivePath, targetDir, expectedManifestDigest: reference.manifestDigest });
      return true;
    } catch { return false; }
  };

  it("refuses every kind of bad save in a process without rights", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    const saved = await run.save(), good = await reference(saved), body = Buffer.from("made-up content\n");
    expect(await openSaveApart(storage, good)).toMatchObject({ outcome: "opened", files: expect.any(Number) });
    for (const attempt of ["require('fs').readFileSync('/etc/hostname')", "require('fs').writeFileSync('written','')", "require('child_process').execSync('true')",
      "new (require('worker_threads').Worker)('',{eval:true})"]) {
      const { stdout } = await exec(process.execPath, [...WITHOUT_RIGHTS, "-e", `try{${attempt};console.log('allowed')}catch(error){console.log(error.code)}`], { cwd: directory });
      expect(stdout.trim(), attempt).toBe("ERR_ACCESS_DENIED");
    }
    const folder = { path: "a", type: "directory", mode: 0o755 }, link = (name: string, target: string) => ({ path: name, type: "symlink", target });
    const bomb = deflateRawSync(Buffer.alloc(50 * MB));
    const bad: Array<[string, Buffer, string, Parameters<typeof badSave>[2]?, Parameters<typeof openSaveApart>[2]?]> = [
      ["a path upwards", pack([fileEntry("../outside", body)], [body]), "invalid_entry"],
      ["a path upwards in the middle", pack([folder, fileEntry("a/../../outside", body)], [body]), "invalid_entry"],
      ["an absolute path", pack([fileEntry("/etc/outside", body)], [body]), "invalid_entry"],
      ["a link that leads out", pack([folder, link("a/out", "../../outside")]), "unsafe_symlink"],
      ["an absolute link", pack([link("out", "/etc/passwd")]), "unsafe_symlink"],
      ["a link that leads out and back in", pack([folder, link("a/out", "../../a/file")]), "unsafe_symlink"],
      ["a file below a link", pack([link("a", "."), fileEntry("a/file", body)], [body]), "invalid_parent"],
      ["one path twice", pack([fileEntry("file", body), fileEntry("file", body)], [body, body]), "invalid_entry"],
      ["a device", pack([{ path: "disk", type: "device", mode: 0o600 }]), "invalid_type"],
      ["a mode with more rights", pack([fileEntry("file", body, { mode: 0o4755 })], [body]), "invalid_mode"],
      ["another content than listed", pack([fileEntry("file", body)], [Buffer.from("other content \n\n")]), "file_hash_mismatch"],
      ["a file that ends early", pack([fileEntry("file", body)], [body.subarray(3)]), "truncated"],
      ["bytes behind the last file", pack([fileEntry("file", body)], [body, body]), "size_mismatch"],
      ["a small file that expands without end", pack([fileEntry("file", body)], [bomb], table(body.length, [[1, bomb.length]])), "file_size_exceeded"],
      ["more than the limit when expanded", pack([fileEntry("file", body, { size: 65 * 1024 ** 3 })], [bomb], table(65 * 1024 ** 3, [[1, bomb.length]])), "expanded_too_large"],
      ["too many files", pack(Array.from({ length: 30 }, (_, index) => fileEntry(`file-${index}`, body)), Array.from({ length: 30 }, () => body)), "entry_limit", {}, { limits: { entries: 29 } }],
      ["a list without end", pack([fileEntry("file", body)], [body]), "manifest_too_large", {}, { limits: { manifestBytes: 20 } }],
      ["too slow", pack([fileEntry("file", body)], [body]), "time_limit", {}, { timeLimitMs: 1 }],
      ["another list than announced", pack([fileEntry("file", body)], [body]), "manifest_mismatch", { manifest: sha256("another") }],
      ["a broken seal", pack([fileEntry("file", body)], [body]), "authentication_failed", { sealed: bytes => { bytes[bytes.length - 1]! ^= 1; return bytes; } }],
      ["no archive at all", randomBytes(5_000), "invalid_header"],
      // Lists that say the same in other words: a restore writes the list anew before it takes the checksum, and refuses these.
      ["a list written with spaces", pack([fileEntry("file", body)], [body], undefined, list => JSON.stringify(list, null, 1)), "manifest_mismatch"],
      ["a list that names a key twice", pack([fileEntry("file", body)], [body], undefined, list => JSON.stringify(list).replace('"mode":420', '"mode":384,"mode":420')), "manifest_mismatch"],
      ["a list with a space behind it", pack([fileEntry("file", body)], [body], undefined, list => `${JSON.stringify(list)} `), "manifest_mismatch"],
    ];
    for (const [name, archive, reason, change, options] of bad) {
      const reference = await badSave(await snapshot(saved.id), archive, change);
      expect.soft(await openSaveApart(storage, reference, options), name).toEqual({ outcome: "refused", reason });
      // Such a list already keeps the save from counting at all.
      if (reason === "manifest_mismatch") await expect.soft(readSavedArchiveList(storage, reference), name).rejects.toThrow("remote_workspace_snapshot_archive_invalid");
      // Nothing that a restore refuses may be called opened. The limits are the checker's own.
      if (!options) expect.soft(await restores(reference), name).toBe(false);
    }
    // And the other way round: good packs of both formats open in both.
    for (const archive of [pack([folder, fileEntry("a/file", body), link("a/link", "file")], [body]),
      pack([fileEntry("file", body)], [deflateRawSync(body)], table(body.length, [[1, deflateRawSync(body).length]]))]) {
      const reference = await badSave(await snapshot(saved.id), archive);
      expect(await openSaveApart(storage, reference)).toMatchObject({ outcome: "opened" }); expect(await restores(reference)).toBe(true);
    }
    expect(await openSaveApart(storage, { ...good, objectKey: good.objectKey.replace(/[^/]+$/, "gone.pcws") } as WorkspaceSnapshotRef)).toEqual({ outcome: "unknown", reason: "object_missing" });
  }, 180_000);

  it("reports a bad save at once, closes the direct way for its company, and the next turn saves the folder again", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    const before = await tree(run.root), saved = await run.save({ boundary: "earlier" }), body = Buffer.from("made-up content\n");
    await badSave(saved, pack([fileEntry("file", body)], [Buffer.from("other content \n\n")]), { manifest: undefined });
    const digest = (await snapshot(saved.id)).manifestDigest;
    expect(await checker().tick()).toEqual({ opened: 0, failed: 1, unknown: 0 });
    expect(directSaveMark(await snapshot(saved.id))!.check).toMatchObject({ state: "failed", reason: "file_hash_mismatch" });
    expect(logged.filter(line => line.includes("direct_save_check_failed") && line.includes('"page":true') && line.includes(saved.id))).toHaveLength(1);
    expect(await db.select({ action: activityLog.action }).from(activityLog).where(eq(activityLog.entityId, run.workspaceId))).toContainEqual({ action: "workspace.snapshot_check_failed" });

    // Nothing in the folder changed since. It's saved all the same, and through the server.
    await db.update(executionWorkspaceSnapshots).set({ manifestDigest: saved.manifestDigest }).where(eq(executionWorkspaceSnapshots.id, saved.id));
    expect(digest).not.toBe(saved.manifestDigest);
    told = [];
    const healed = await run.save();
    expect(healed.id).not.toBe(saved.id); expect(isDirect(healed)).toBe(false); expect(told).toEqual([]);
    expect(work(await tree(await restored(healed)))).toEqual(work(before));
  }, 120_000);

  it("keeps the last opened save until a newer one has been opened", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    const opened = await run.save({ boundary: "earlier" });
    expect(await checker().tick()).toMatchObject({ opened: 1 });
    await fs.writeFile(path.join(run.root, "code.txt"), "one more turn\n");
    const newer = await run.save();
    await run.end();
    await db.execute(sql`update execution_workspace_snapshots set metadata = jsonb_set(metadata, '{directSave,check}', '{"state":"none"}') where id = ${newer.id}::uuid`);

    // The newer one can't be opened while its object is damaged: then the older one stays, however long ago it was replaced.
    const real = await snapshot(newer.id), later = new Date(Date.now() + 30 * DAY), body = Buffer.from("made-up content\n");
    await badSave(real, pack([fileEntry("../outside", body)], [body]));
    await cleanUp(later); await cleanUp(new Date(later.getTime() + 30 * DAY));
    expect(await snapshot(opened.id)).toMatchObject({ status: "committed", deleteAfter: null });
    expect((await storage.headObject(ids.company, opened.objectKey!)).exists).toBe(true);
    expect(directSaveMark(await snapshot(newer.id))!.check).toMatchObject({ state: "failed", reason: "invalid_entry" });

    // Whole again and opened by nobody: the clean-up has it opened itself, and only then lets the older one go.
    await db.update(executionWorkspaceSnapshots).set({ objectKey: real.objectKey, sha256: real.sha256, byteSize: real.byteSize, key: real.key, manifestDigest: real.manifestDigest,
      metadata: real.metadata }).where(eq(executionWorkspaceSnapshots.id, newer.id));
    await cleanUp(new Date(later.getTime() + 60 * DAY)); await cleanUp(new Date(later.getTime() + 90 * DAY));
    expect((await snapshot(opened.id)).status).toBe("deleted");
    expect((await storage.headObject(ids.company, opened.objectKey!)).exists).toBe(false);
    expect(directSaveMark(await snapshot(newer.id))!.check).toMatchObject({ state: "opened" });
    expect((await storage.headObject(ids.company, newer.objectKey!)).exists).toBe(true);
  }, 120_000);

  it("notices a wrong \"nothing changed\" and saves what it missed", async () => {
    const run = await nextRun();
    await largeFolder(run.root);
    const cache = path.join(run.root, ".paperclip-runtime", "workspace-capture-cache", "record.json");
    await new Promise(done => setTimeout(done, 2_100));
    const first = await run.save({ boundary: "turn-0" }), record = JSON.parse(await fs.readFile(cache, "utf8"));
    // True claims come first: they are believed, or proved and then believed.
    for (let turn = 1; turn < 4; turn++) expect((await run.save({ boundary: `true-${turn}` })).id).toBe(first.id);
    expect(logged.join("\n")).not.toContain("workspace_unchanged_claim_false");

    await fs.writeFile(path.join(run.root, "code.txt"), "this change goes unnoticed\n");
    await fs.writeFile(path.join(run.root, "added.txt"), "and this one too\n");
    // The computer's record is wrong from here on: it holds the folder's present state beside the list of the old one.
    const wrong = async () => {
      const { stdout } = await exec("node", ["-e", `${(await import("./remote-workspace-transport.js")).CAPTURE_FINGERPRINT.replace(/^/, "const fs=require('node:fs/promises'),path=require('node:path');")}
        treeFingerprint(process.argv[1],60000).then(f=>process.stdout.write(f.digest))`, run.root]);
      await fs.writeFile(cache, JSON.stringify({ ...record, fingerprint: stdout }));
    };
    let turns = 0, saved = first;
    while (saved.id === first.id && turns < 400) { await wrong(); saved = await run.save({ boundary: `wrong-${turns++}` }); }
    expect(saved.id).not.toBe(first.id);
    expect(await fs.readFile(path.join(await restored(saved), "code.txt"), "utf8")).toBe("this change goes unnoticed\n");
    expect(logged.filter(line => line.includes("workspace_unchanged_claim_false") && line.includes('"missed":2'))).toHaveLength(1);
    expect(await db.select({ action: activityLog.action }).from(activityLog).where(eq(activityLog.entityId, run.workspaceId))).toContainEqual({ action: "workspace.unchanged_claim_false" });
  }, 600_000);

  it("doesn't count a repository's index as a missed change", () => {
    const list = (entries: unknown[]) => Buffer.from(JSON.stringify({ entries }));
    const before = [{ path: ".git/index", sha256: "a" }, { path: "code.txt", sha256: "a" }, { path: "gone.txt", sha256: "a" }];
    expect(missedChanges(list(before), list([{ path: ".git/index", sha256: "b" }, ...before.slice(1)]))).toBe(0);
    expect(missedChanges(list(before), list([before[0], { path: "code.txt", sha256: "b" }, { path: "new.txt", sha256: "a" }]))).toBe(3);
  });
});
