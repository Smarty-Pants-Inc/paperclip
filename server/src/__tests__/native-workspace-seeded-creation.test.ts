// Keep reason: never-OK real-transfer confinement and session/conversation/lease invariance.
import { constants, promises as fs } from "node:fs";
import { createHash, randomUUID } from "node:crypto";
import { spawn, execFile } from "node:child_process";
import { promisify } from "node:util";
import os from "node:os";
import path from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { createDb, companies, agents, projects, environments, executionWorkspaces, heartbeatRuns, environmentLeases, issues, issueComments, agentTaskSessions } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { controllerWorkspaceSeedMetadata, readNativeWorkspaceSeedSource, SEED_SOURCE_KEY, SEED_REGISTRY_NAME, type NativeWorkspaceSeedCandidate } from "../services/native-runtime/native-workspace-seed-candidate.js";
import { nativeWorkspaceTreeDigest, type SeedTreeRecord } from "../services/native-runtime/native-workspace-seed-verifier.js";
import { nativeWorkspaceSyncStateRoot, nativeWorkspaceSyncInternals, prepareNativeWorkspaceSync } from "../services/native-runtime/native-workspace-sync.js";

const exec = promisify(execFile);
const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported && process.platform === "linux" ? describe : describe.skip;
const sha = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");
function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object") return `{${Object.entries(value).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).map(([key, value]) => `${JSON.stringify(key)}:${canonical(value)}`).join(",")}}`;
  return JSON.stringify(value);
}
async function metadataDigest(root: string) {
  const rows: SeedTreeRecord[] = [];
  async function visit(relative: string) {
    const full = path.join(root, relative), stat = await fs.lstat(full);
    if (stat.isDirectory()) { rows.push([relative, "dir", String(stat.mode & 0o7777), ""]); for (const name of await fs.readdir(full)) await visit(relative ? `${relative}/${name}` : name); }
    else rows.push([relative, "file", String(stat.mode & 0o7777), sha(await fs.readFile(full))]);
  }
  await visit(""); return nativeWorkspaceTreeDigest(rows);
}

// The fixture includes real Git packing, worker startup and PostgreSQL. Its
// envelope is separate from the verifier's unchanged 15s scan / 20s RPC request.
suite("created seed admission through the real command-managed transport", { timeout: 60000 }, () => {
  let db: ReturnType<typeof createDb>, stop: (() => Promise<void>) | undefined;
  const roots: string[] = [];
  beforeAll(async () => { const started = await startEmbeddedPostgresTestDatabase("native-workspace-seeded-creation"); stop = started.cleanup; db = createDb(started.connectionString); });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await stop?.(); });
  afterEach(async () => { vi.unstubAllEnvs(); for (const root of roots.splice(0)) await fs.rm(root, { recursive: true, force: true }); });

  async function fixture() {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), "seed-admission-")); roots.push(root);
    vi.stubEnv("PAPERCLIP_HOME", path.join(root, "instance")); vi.stubEnv("PAPERCLIP_INSTANCE_ID", "seed-test");
    vi.stubEnv("GIT_CONFIG_GLOBAL", "/dev/null"); vi.stubEnv("GIT_CONFIG_NOSYSTEM", "1"); vi.stubEnv("GIT_TERMINAL_PROMPT", "0");
    const local = path.join(root, "local"), remote = path.join(root, "remote"); await fs.mkdir(local);
    await fs.writeFile(path.join(local, "work.txt"), "authoritative\n"); await fs.writeFile(path.join(local, ".gitignore"), "ignored/\n");
    await exec("git", ["init", "-b", "task", local]); await exec("git", ["-C", local, "add", "."]);
    await exec("git", ["-C", local, "-c", "core.hooksPath=/dev/null", "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-m", "base"]);
    const head = (await exec("git", ["-C", local, "rev-parse", "HEAD"])).stdout.trim(); await fs.cp(local, remote, { recursive: true });
    const companyId = randomUUID(), projectId = randomUUID(), workspaceId = randomUUID(), agentId = randomUUID(), environmentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Guard", issuePrefix: `T${companyId.replace(/-/g, "").slice(0, 12)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Guard", role: "engineer", adapterType: "paperclip_runner" });
    await db.insert(projects).values({ id: projectId, companyId, name: "Real transport guard" });
    await db.insert(environments).values({ id: environmentId, name: `guard-${environmentId}`, driver: "sandbox", config: { provider: "fake", image: "test" } });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, projectId, name: "Guard", mode: "isolated", strategyType: "git_worktree", cwd: local });
    await db.insert(issues).values({ id: issueId, companyId, projectId, title: "Conversation sentinel", status: "todo" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "manual", status: "running", sessionIdBefore: "provider-session", sessionIdAfter: "provider-session", runnerProfileJson: { conversationId: "conversation", sessionId: "session" }, contextSnapshot: { conversation: "unchanged" } });
    await db.insert(issueComments).values({ companyId, issueId, body: "Keep this comment", authorAgentId: agentId });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId, sessionDisplayId: "provider-session", sessionParamsJson: { conversationId: "conversation" }, lastRunId: runId });
    const config = { provider: "fake", image: `image@sha256:${"a".repeat(64)}`, reuseLease: false };
    const metadata = controllerWorkspaceSeedMetadata({ seedFeatureAvailable: true, metadata: { sandboxLeaseAcquisition: { outcome: "created" }, sandboxProviderPlugin: true }, outcome: "created", companyId, environmentId, runId, provider: "fake", providerLeaseId: "allocation", effectiveConfig: config, immutableSnapshotId: null, executionPath: "plugin" });
    const [lease] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: runId, executionWorkspaceId: workspaceId, issueId, provider: "fake", providerLeaseId: "allocation", status: "active", leasePolicy: "ephemeral", metadata }).returning();
    const protectedLeaseIds: string[] = [];
    for (const name of ["predecessor", "unrelated"]) { const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, provider: "fake", providerLeaseId: name, status: "released", leasePolicy: "ephemeral", metadata: { conversationId: name, [SEED_SOURCE_KEY]: "not-yours" } }).returning(); protectedLeaseIds.push(row.id); }
    const sessionFile = path.join(root, "retained-session.jsonl"); await fs.writeFile(sessionFile, "conversation session bytes\n", { mode: 0o600 });
    const commands: Array<Parameters<CommandManagedRuntimeRunner["execute"]>[0]> = [];
    let beforeVerify: (() => Promise<void>) | undefined;
    let tracePrefix: string | undefined;
    let launchFault: "timeout" | "error" | "malformed" | "upload" | "missing-interpreter" | "shell-profile" | "loader-influence" | undefined;
    const runner: CommandManagedRuntimeRunner = { execute: async input => {
      commands.push(input); const verifier = input.command === "/usr/bin/env";
      if (verifier) await beforeVerify?.();
      if (verifier && launchFault === "error") throw new Error("private diagnostic");
      if (!verifier && launchFault === "upload") throw new Error("upload failed");
      const startedAt = new Date().toISOString();
      const result = await new Promise<Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>>((resolve, reject) => {
        let command = input.command, args = input.args ?? [];
        if (verifier && launchFault === "missing-interpreter") args = args.map(arg => arg === "/usr/bin/python3" ? "/missing-seed-interpreter" : arg);
        if (verifier && launchFault === "shell-profile") {
          // The actual outer shell sources an inherited profile before env -i.
          command = "/bin/bash";
          args = ["--noprofile", "--norc", "-c", 'source "$1"; shift; exec "$@"', "seed-profile", path.join(root, "inherited-profile"), input.command, ...args];
        }
        if (verifier && tracePrefix) {
          args = ["-f", "-yy", "-s", "256", "-e", "trace=%file,read,readv,pread64,getdents64", "-o", `${tracePrefix}.strace`, "--", command, ...args];
          command = "/usr/bin/strace";
        }
        const env = { ...process.env, ...input.env, ...(verifier && launchFault === "loader-influence" ? { LD_PRELOAD: "/missing-seed-loader.so" } : {}) };
        const child = spawn(command, args, { cwd: input.cwd, env, stdio: ["pipe", "pipe", "pipe"] }); let stdout = "", stderr = "", timedOut = false;
        const timer = setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, input.timeoutMs ?? 20000);
        child.stdout.on("data", bytes => { stdout += bytes; }); child.stderr.on("data", bytes => { stderr += bytes; });
        child.on("error", error => { clearTimeout(timer); reject(error); }); child.on("close", (exitCode, signal) => { clearTimeout(timer); resolve({ exitCode, signal, timedOut, stdout, stderr, pid: child.pid ?? null, startedAt, finishedAt: new Date().toISOString(), durationMs: 0 }); }); child.stdin.end(input.stdin ?? "");
      });
      return verifier && launchFault === "timeout" ? { ...result, timedOut: true, exitCode: null }
        : verifier && launchFault === "malformed" ? { ...result, stdout: "{}\n" } : result;
    } };
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey: "fake", environmentId, leaseId: lease.id, remoteCwd: remote, sandboxLeaseAcquisition: { outcome: "created", providerLeaseId: "allocation" }, runner };
    const source = metadata[SEED_SOURCE_KEY] as Record<string, unknown>;
    const candidate: NativeWorkspaceSeedCandidate = { publicationId: "audit", companyId, projectId, environmentId, provider: "fake", source: source.source as NativeWorkspaceSeedCandidate["source"], accountConfigSha256: source.accountConfigSha256 as string, remoteRoot: remote, cleanContract: "paperclip.project-seed-clean/v2",
      launch: { contract: "paperclip.seed-launch/v1", qualificationId: "local-guard-only", executePath: "plugin", normalizationEvidence: "local-normalization-guard", timeoutEvidence: "local-timeout-guard", launcherMs: 20000, commandMs: 20000, stdinMs: 0, rpcMs: 50000, cleanupMs: 0, settlementMs: 0, interpreterAndStdlib: true, shellProfilesAndLoader: true, privateStdinAndCleanup: true, normalReturnMeansExited: true, exclusiveThroughStartup: true, noStartupWriters: true }, repositories: [{ path: "", headCommit: head, branchName: "task", originUrl: null, gitSha256: await metadataDigest(path.join(remote, ".git")) }] };
    const stateRoot = nativeWorkspaceSyncStateRoot(); await fs.mkdir(stateRoot, { recursive: true, mode: 0o700 });
    const publish = () => fs.writeFile(path.join(stateRoot, SEED_REGISTRY_NAME), canonical({ version: 1, entries: [candidate] }) + "\n", { mode: 0o600 }); await publish();
    const protectedRows = async () => ({ sessions: await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.companyId, companyId)), comments: await db.select().from(issueComments).where(eq(issueComments.companyId, companyId)), issue: await db.select().from(issues).where(eq(issues.id, issueId)), leases: (await db.select().from(environmentLeases).where(eq(environmentLeases.companyId, companyId))).filter(row => protectedLeaseIds.includes(row.id)) });
    const beforeRows = await protectedRows();
    let beforeLease = await db.select().from(environmentLeases).where(eq(environmentLeases.id, lease.id));
    let expectedOutcome: "created" | "resumed" | "replacement" = "created";
    const beforeSession = await fs.stat(sessionFile);
    async function invariant() {
      expect(await protectedRows()).toEqual(beforeRows); expect(await db.select().from(environmentLeases).where(eq(environmentLeases.id, lease.id))).toEqual(beforeLease);
      const after = await fs.stat(sessionFile); expect(after.mtimeMs).toBe(beforeSession.mtimeMs); expect(after.atimeMs).toBe(beforeSession.atimeMs); expect(await fs.readFile(sessionFile, "utf8")).toBe("conversation session bytes\n");
      const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)); expect(row).toMatchObject({ sessionIdBefore: "provider-session", sessionIdAfter: "provider-session", contextSnapshot: { conversation: "unchanged" }, runnerProfileJson: { conversationId: "conversation", sessionId: "session" } });
      expect(target.sandboxLeaseAcquisition?.outcome).toBe(expectedOutcome); expect((lease.metadata?.sandboxLeaseAcquisition as Record<string, unknown>).outcome).toBe(expectedOutcome);
    }
    const events: Array<{ eventType: string; message?: string; payload?: unknown }> = [];
    async function managed(shape: "root-plus-managed" | "container-managed", child = "project_Name-123") {
      const staging = path.join(root, "managed-copy"), repoPath = `.paperclip-repositories/${child}`;
      await fs.cp(local, staging, { recursive: true });
      await fs.mkdir(path.join(local, ".paperclip-repositories"));
      await fs.cp(staging, path.join(local, repoPath), { recursive: true });
      await fs.mkdir(path.join(local, repoPath, "src", "x", "y"), { recursive: true });
      await fs.writeFile(path.join(local, repoPath, "src", "x", "y", "ordinary.txt"), "DUMMY ordinary repository content\n");
      if (shape === "container-managed") await fs.rm(path.join(local, ".git"), { recursive: true });
      await fs.rm(remote, { recursive: true }); await fs.cp(local, remote, { recursive: true });
      candidate.repositories = [
        ...(shape === "root-plus-managed" ? candidate.repositories : []),
        { path: repoPath, headCommit: head, branchName: "task", originUrl: null, gitSha256: await metadataDigest(path.join(remote, repoPath, ".git")) },
      ];
      await publish(); return repoPath;
    }
    return { root, local, remote, head, runId, candidate, target, lease, publish, commands, events, invariant, managed,
      dropProject: () => db.update(executionWorkspaces).set({ projectId: null }).where(eq(executionWorkspaces.id, workspaceId)),
      revokeReceipt: async () => {
        const metadata = { ...lease.metadata }; delete metadata[SEED_SOURCE_KEY];
        await db.update(environmentLeases).set({ metadata }).where(eq(environmentLeases.id, lease.id));
        beforeLease = await db.select().from(environmentLeases).where(eq(environmentLeases.id, lease.id));
      },
      setExecutionPath: async (executionPath: "plugin" | "builtin") => {
        lease.metadata = { ...lease.metadata, sandboxProviderPlugin: executionPath === "plugin",
          [SEED_SOURCE_KEY]: { ...readNativeWorkspaceSeedSource(lease.metadata?.[SEED_SOURCE_KEY]), executionPath } };
        await db.update(environmentLeases).set({ metadata: lease.metadata }).where(eq(environmentLeases.id, lease.id));
        beforeLease = await db.select().from(environmentLeases).where(eq(environmentLeases.id, lease.id));
      },
      trace: (prefix: string) => { tracePrefix = prefix; },
      beforeVerify: (fn: () => Promise<void>) => { beforeVerify = fn; }, fault: (value: typeof launchFault) => { launchFault = value; },
      setAcquisition: async (outcome: "resumed" | "replacement") => {
        expectedOutcome = outcome;
        Object.assign(target, { sandboxLeaseAcquisition: { outcome, providerLeaseId: "allocation" } });
        lease.metadata = { ...lease.metadata, sandboxLeaseAcquisition: { outcome } };
        await db.update(environmentLeases).set({ metadata: lease.metadata }).where(eq(environmentLeases.id, lease.id));
        beforeLease = await db.select().from(environmentLeases).where(eq(environmentLeases.id, lease.id));
      },
      prepare: (options: { sameRunRecovery?: boolean } = {}) => prepareNativeWorkspaceSync({ db, companyId, workspaceId, runId, workspaceLocalDir: local, target, lease: lease as EnvironmentLease, ...options, onEvent: async event => { events.push(event); } }) };
  }

  it("skips all repository transfers only after a real exact scan, retaining usable durable recovery", async () => {
    const f = await fixture(); const prepared = await f.prepare(); expect(prepared?.mode).toBe("adopt_remote"); expect(f.commands.every(command => command.command === "/usr/bin/env")).toBe(true);
    expect(f.events).toContainEqual(expect.objectContaining({ message: "seed verified, upload skipped", payload: expect.objectContaining({ workspaceArchiveFiles: 0, workspaceArchiveBytes: 0 }) }));
    const seed = nativeWorkspaceSyncInternals.durableSeedPaths(f.runId), restored = path.join(f.root, "recovered"); await fs.mkdir(restored);
    await exec("tar", ["-xf", seed.gitArchivePath, "-C", restored]); await exec("tar", ["-xf", seed.workspaceArchivePath, "-C", restored]);
    expect(await fs.readFile(path.join(restored, "work.txt"), "utf8")).toBe("authoritative\n"); expect((await exec("git", ["-C", restored, "rev-parse", "HEAD"])).stdout.trim()).toBe(f.head); expect((await exec("git", ["-C", restored, "branch", "--show-current"])).stdout.trim()).toBe("task");
    await f.invariant(); await prepared?.cleanup();
  });
  it.each((["root-plus-managed", "container-managed"] as const).flatMap(shape =>
    ["project_Name-123", `task-repo-${"a".repeat(24)}`].map(child => [shape, child] as const)))
    ("admits the stock %s layout with %s through NWS without uploading", async (shape, child) => {
    const f = await fixture(), repoPath = await f.managed(shape, child);
    const held = await fs.open(path.join(f.remote, repoPath, "work.txt"), "r");
    let prepared: Awaited<ReturnType<typeof f.prepare>> | undefined;
    try {
      const before = await held.stat();
      const evidenceDir = process.env.PAPERCLIP_SEED_TEST_EVIDENCE_DIR ?? f.root;
      await fs.mkdir(evidenceDir, { recursive: true, mode: 0o700 });
      const prefix = path.join(evidenceDir, `managed-${shape}-${child}`); f.trace(prefix);
      let error: unknown;
      try { prepared = await f.prepare(); } catch (caught) { error = caught; }
      const verifierCommands = f.commands.filter(command => command.command === "/usr/bin/env").length;
      const trace = verifierCommands ? await fs.readFile(`${prefix}.strace`, "utf8") : "";
      const reads = trace.split("\n").filter(line => /\bread\(/.test(line) && line.includes(path.join(f.remote, repoPath, "work.txt")));
      const after = await held.stat();
      await fs.writeFile(`${prefix}.json`, JSON.stringify({ shape, repoPath, mode: prepared?.mode ?? null,
        error: error instanceof Error ? error.message : null, verifierCommands, repositoryReads: reads.length,
        beforeLinks: before.nlink, afterLinks: after.nlink,
        uploadCommands: f.commands.filter(command => command.command !== "/usr/bin/env").length,
        admissionEvents: f.events.filter(event => event.eventType === "run.workspace.seed_admission").length }, null, 2), { mode: 0o600 });
      expect(error).toBeUndefined(); expect(prepared?.mode).toBe("adopt_remote");
      expect(verifierCommands).toBe(1); expect(reads.length).toBeGreaterThan(0);
      expect(after.nlink).toBe(before.nlink);
      expect(f.commands.every(command => command.command === "/usr/bin/env")).toBe(true);
      expect(f.events).toContainEqual(expect.objectContaining({ message: "seed verified, upload skipped" }));
      await f.invariant();
    } finally { await held.close(); await prepared?.cleanup(); }
  });
  it.each(["changed", "stale", "branch", "ignored", "hidden-repo", "git-config", "git-hook", "git-fsmonitor", "directory-mode"])("reconciles %s by the actual wipe/stage transport, not overlay adoption", async mutation => {
    const f = await fixture();
    if (mutation === "changed") await fs.writeFile(path.join(f.remote, "work.txt"), "changed");
    if (mutation === "stale") { await exec("git", ["-C", f.remote, "-c", "core.hooksPath=/dev/null", "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "--allow-empty", "-m", "other"]); }
    if (mutation === "branch") await exec("git", ["-C", f.remote, "checkout", "-b", "other"]);
    if (mutation === "ignored" || mutation === "hidden-repo") { await fs.mkdir(path.join(f.remote, "ignored", ".git"), { recursive: true }); await fs.writeFile(path.join(f.remote, "ignored", "private"), "unexpected"); }
    const gitMarker = path.join(f.root, "inherited-git-ran"), foreignConfig = path.join(f.root, "foreign-config");
    let foreignBefore: Awaited<ReturnType<typeof fs.stat>> | undefined;
    if (mutation === "git-config") {
      await fs.writeFile(foreignConfig, "[core]\nfilemode = true\n"); foreignBefore = await fs.stat(foreignConfig);
      await fs.appendFile(path.join(f.remote, ".git", "config"), `\n[include]\npath = ${foreignConfig}\n`);
    }
    if (mutation === "git-hook" || mutation === "git-fsmonitor") {
      const hook = path.join(f.remote, ".git", "hooks", mutation === "git-hook" ? "post-checkout" : "fsmonitor");
      await fs.writeFile(hook, `#!/bin/sh\nprintf ran > '${gitMarker}'\n`, { mode: 0o755 });
      if (mutation === "git-fsmonitor") await fs.appendFile(path.join(f.remote, ".git", "config"), `\n[core]\nfsmonitor = ${hook}\n`);
    }
    if (mutation === "directory-mode") await fs.chmod(f.remote, 0o700);
    const prepared = await f.prepare(); expect(prepared?.mode).toBe("host_current"); expect(f.commands.some(command => command.command !== "/usr/bin/env")).toBe(true);
    expect(await fs.readFile(path.join(f.remote, "work.txt"), "utf8")).toBe("authoritative\n"); expect((await exec("git", ["-C", f.remote, "rev-parse", "HEAD"])).stdout.trim()).toBe(f.head); expect((await exec("git", ["-C", f.remote, "branch", "--show-current"])).stdout.trim()).toBe("task");
    await expect(fs.stat(path.join(f.remote, "ignored"))).rejects.toMatchObject({ code: "ENOENT" }); expect(f.events.some(event => event.message?.startsWith("verify failed:") && event.message.endsWith(", uploaded"))).toBe(true);
    await expect(fs.stat(gitMarker)).rejects.toMatchObject({ code: "ENOENT" });
    if (foreignBefore) { const after = await fs.stat(foreignConfig); expect(after.atimeMs).toBe(foreignBefore.atimeMs); expect(after.mtimeMs).toBe(foreignBefore.mtimeMs); }
    await f.invariant(); await prepared?.cleanup();
  });
  it.each(["company", "project", "account", "source", "root", "launch", "interpreter", "normalization-evidence", "timeout-evidence", "budget", "execute-path", "revoked"])("keeps today's upload without a verifier for unauthorized %s", async mismatch => {
    const f = await fixture(); if (mismatch === "company") f.candidate.companyId = randomUUID(); if (mismatch === "project") f.candidate.projectId = randomUUID(); if (mismatch === "account") f.candidate.accountConfigSha256 = "b".repeat(64); if (mismatch === "source") f.candidate.source.id = `other@sha256:${"b".repeat(64)}`; if (mismatch === "root") f.candidate.remoteRoot += "-wrong"; if (mismatch === "launch") (f.candidate.launch as Record<string, unknown>).shellProfilesAndLoader = false;
    const launch = f.candidate.launch as Record<string, unknown>;
    if (mismatch === "interpreter") launch.interpreterAndStdlib = false;
    if (mismatch === "normalization-evidence") launch.normalizationEvidence = "";
    if (mismatch === "timeout-evidence") launch.timeoutEvidence = "";
    if (mismatch === "budget") launch.rpcMs = 300000;
    if (mismatch === "execute-path") { launch.executePath = "builtin"; launch.rpcMs = 20000; }
    await f.publish(); if (mismatch === "revoked") await fs.rm(path.join(nativeWorkspaceSyncStateRoot(), SEED_REGISTRY_NAME));
    const prepared = await f.prepare(); expect(prepared?.mode).toBe("host_current"); expect(f.commands.some(command => command.command === "/usr/bin/env")).toBe(false); await f.invariant(); await prepared?.cleanup();
  });
  it.each(["absent", "empty"] as const)("registry OFF: %s keeps the ordinary synchronization decision", async state => {
    const f = await fixture();
    const registry = path.join(nativeWorkspaceSyncStateRoot(), SEED_REGISTRY_NAME);
    if (state === "absent") await fs.rm(registry);
    else await fs.writeFile(registry, canonical({ version: 1, entries: [] }) + "\n", { mode: 0o600 });
    const prepared = await f.prepare();
    const decision = JSON.stringify({ mode: prepared?.mode, events: f.events });
    expect(prepared?.mode).toBe("host_current");
    expect(f.commands.some(command => command.command === "/usr/bin/env")).toBe(false);
    expect(f.events.some(event => event.eventType === "run.workspace.seed_admission")).toBe(false);
    if (process.env.PAPERCLIP_SEED_TEST_EVIDENCE_DIR) {
      await fs.mkdir(process.env.PAPERCLIP_SEED_TEST_EVIDENCE_DIR, { recursive: true, mode: 0o700 });
      await fs.writeFile(path.join(process.env.PAPERCLIP_SEED_TEST_EVIDENCE_DIR, `off-${state}-decision.json`), decision, { mode: 0o600 });
    }
    await f.invariant(); await prepared?.cleanup();
  });
  it.each(["no-project", "builtin-execute", "same-run-no-descriptor"])("does not enter admission for excluded %s", async excluded => {
    const f = await fixture();
    if (excluded === "no-project") await f.dropProject();
    if (excluded === "builtin-execute") { await f.setExecutionPath("builtin"); expect(readNativeWorkspaceSeedSource(f.lease.metadata?.[SEED_SOURCE_KEY])?.executionPath).toBe("builtin"); f.candidate.launch.executePath = "builtin"; f.candidate.launch.rpcMs = 20000; await f.publish(); }
    const prepared = await f.prepare({ sameRunRecovery: excluded === "same-run-no-descriptor" });
    expect(prepared?.mode).toBe("host_current"); expect(f.commands.some(command => command.command === "/usr/bin/env")).toBe(false);
    expect(f.events.some(event => event.eventType === "run.workspace.seed_admission")).toBe(false);
    await f.invariant(); await prepared?.cleanup();
  });
  it.each(["missing", "corrupt"])("rebuilds %s durable input from the captured source before a safe mismatch upload", async mutation => {
    const f = await fixture(); await fs.writeFile(path.join(f.remote, "work.txt"), "force mismatch");
    f.beforeVerify(async () => {
      const seed = nativeWorkspaceSyncInternals.durableSeedPaths(f.runId);
      if (mutation === "missing") await fs.rm(seed.workspaceArchivePath);
      else await fs.writeFile(seed.gitArchivePath, "not an archive");
    });
    const prepared = await f.prepare(); expect(prepared?.mode).toBe("host_current");
    const seed = nativeWorkspaceSyncInternals.durableSeedPaths(f.runId), restored = path.join(f.root, "rebuilt"); await fs.mkdir(restored);
    await exec("tar", ["-xf", seed.gitArchivePath, "-C", restored]); await exec("tar", ["-xf", seed.workspaceArchivePath, "-C", restored]);
    expect(await fs.readFile(path.join(restored, "work.txt"), "utf8")).toBe("authoritative\n");
    expect((await exec("git", ["-C", restored, "rev-parse", "HEAD"])).stdout.trim()).toBe(f.head);
    expect(await fs.readFile(path.join(f.remote, "work.txt"), "utf8")).toBe("authoritative\n");
    await f.invariant(); await prepared?.cleanup();
  });
  it.each(["resumed", "replacement"] as const)("leaves all conversation/comment/session/lease sentinels intact on excluded %s", async outcome => {
    const f = await fixture(); await f.setAcquisition(outcome);
    const prepared = await f.prepare(); expect(prepared?.mode).toBe("host_current");
    expect(f.commands.some(command => command.command === "/usr/bin/env")).toBe(false);
    expect(f.events.some(event => event.eventType === "run.workspace.seed_admission")).toBe(false);
    await f.invariant(); await prepared?.cleanup();
  });
  it("leaves all sentinels intact on excluded existing-descriptor recovery", async () => {
    const f = await fixture(); const first = await f.prepare(); expect(first?.mode).toBe("adopt_remote");
    const before = f.commands.length; const recovered = await f.prepare({ sameRunRecovery: true });
    expect(recovered?.mode).toBe("adopt_remote"); expect(f.commands.length).toBe(before);
    expect(f.events.filter(event => event.eventType === "run.workspace.seed_admission")).toHaveLength(1);
    await f.invariant(); await recovered?.cleanup(); await first?.cleanup();
  });
  // Never-OK: inherited credential/conversation state inside the workspace is
  // not disposable mismatch data. strace observes the actual remote process;
  // a held FD detects unlink even if staging recreates an identical pathname.
  it.each([
    [".env", ".env"], [".codex/sessions/retained.jsonl", ".codex"],
    ["nested/.env.production", ".env.production"], [".envrc", ".envrc"],
    [".claude/projects/retained.jsonl", ".claude"], [".claude.json", ".claude.json"],
    [".pi/paperclips/retained.jsonl", ".pi"], [".config/gh/hosts.yml", "gh"],
    [".ssh/id_ed25519", ".ssh"], [".aws/credentials", ".aws"],
    [".netrc", ".netrc"], [".git-credentials", ".git-credentials"],
    ["sessions/retained.jsonl", "sessions"], ["archived_sessions/retained.jsonl", "archived_sessions"],
    ["durable-sessions/retained.jsonl", "durable-sessions"], ["pi-sessions/retained.jsonl", "pi-sessions"],
    ["state_5.sqlite", "state_5.sqlite"], [".acpx/sessions/retained.jsonl", ".acpx"],
    [".npmrc", ".npmrc"], [".pypirc", ".pypirc"], ["private.pem", "private.pem"],
    [".docker/config.json", "config.json"], [".kube/config", "config"],
    [".git/.config/gh/hosts.yml", "gh"], [".config/git/credentials", "git"],
    [".gitconfig", ".gitconfig"], ["session_index.jsonl", "session_index.jsonl"],
    ["history.jsonl", "history.jsonl"], ["state_5.sqlite-wal", "state_5.sqlite-wal"],
    ["thread_history_1.sqlite-shm", "thread_history_1.sqlite-shm"],
    // Managed repository contents retain every ordinary seed disqualifier.
    ...["extra", "selected"].flatMap(placement => [
      [".paperclip-repositories/project_Name-123/.env", ".env", placement],
      [".paperclip-repositories/project_Name-123/sub/.paperclip-x/retained.txt", ".paperclip-x", placement],
      [".paperclip-repositories/project_Name-123/.git-credentials", ".git-credentials", placement],
      [".paperclip-repositories/project_Name-123/.ssh/id_ed25519", ".ssh", placement],
      [".paperclip-repositories/project_Name-123/sessions/retained.jsonl", "sessions", placement],
    ]),
    [".paperclip-repositories/project_Name-123/.git/.paperclip-x/retained.txt", ".paperclip-x"],
    [".paperclip-repositories/a.b/retained.txt", "a.b"],
    [".paperclip-repositories/雪/retained.txt", "雪"],
    [".paperclip-repositoriesX/retained.txt", ".paperclip-repositoriesX"],
    ["nested/.paperclip-repositories/child/retained.txt", ".paperclip-repositories"],
    [".PAPERCLIP-repositories/child/retained.txt", ".PAPERCLIP-repositories"],
    // Other .paperclip* names stay a never-OK namespace.
    ...["extra", "selected"].flatMap(placement => [
      [".paperclip-native-config-before", ".paperclip-native-config-before", placement],
      [".paperclip.json", ".paperclip.json", placement],
      [".paperclipfoo", ".paperclipfoo", placement],
      ["sub/.paperclip-x/retained.txt", ".paperclip-x", placement],
      [".paperclipXconfig", ".paperclipXconfig", placement],
      [".paperclip-link", ".paperclip-link", placement, "symlink"],
    ]),
  ].map(([relative, protectedName, placement = "extra", kind = "file"]) => [relative, protectedName, placement, kind] as const))(
    "NEVER-OK: refuses inherited %s before entry access or fallback deletion (%s, %s, %s)", async (relative, protectedName, placement, kind) => {
    const f = await fixture(), sensitive = path.join(f.remote, relative);
    if (relative.startsWith(".paperclip-repositories/project_Name-123/")) await f.managed("root-plus-managed");
    const dummy = "DUMMY-NOT-A-REAL-SECRET-OR-CONVERSATION\\n";
    await fs.mkdir(path.dirname(sensitive), { recursive: true });
    if (kind === "symlink") await fs.symlink("work.txt", sensitive);
    else await fs.writeFile(sensitive, dummy, { mode: 0o600 });
    if (placement === "selected") {
      const selected = path.join(f.local, relative);
      await fs.mkdir(path.dirname(selected), { recursive: true });
      if (kind === "symlink") await fs.symlink("work.txt", selected);
      else await fs.writeFile(selected, dummy, { mode: 0o600 });
    }
    // Linux O_PATH|O_NOFOLLOW holds the symlink itself, not its target, so
    // staging cannot replace it without the original's link count revealing it.
    const held = await fs.open(sensitive, kind === "symlink" ? 0x200000 | constants.O_NOFOLLOW : "r");
    let prepared: Awaited<ReturnType<typeof f.prepare>> | undefined;
    try {
      const before = await held.stat();
      const evidenceDir = process.env.PAPERCLIP_SEED_TEST_EVIDENCE_DIR ?? f.root;
      await fs.mkdir(evidenceDir, { recursive: true, mode: 0o700 });
      const prefix = path.join(evidenceDir, `sensitive-${relative.replace(/[^a-zA-Z0-9.-]/g, "_")}${placement === "selected" ? "-selected" : ""}`);
      f.trace(prefix);
      let error: unknown;
      try { prepared = await f.prepare(); } catch (caught) { error = caught; }
      const verifierCommands = f.commands.filter(command => command.command === "/usr/bin/env").length;
      // A selected protected entry must stop in the controller, before there
      // is any scanner process to trace. Extra entries require an actual trace.
      const rawTrace = placement === "selected" && verifierCommands === 0 ? "" : await fs.readFile(`${prefix}.strace`, "utf8");
      // strace renders non-ASCII path bytes as octal C escapes by default.
      const trace = Buffer.from(rawTrace.replace(/\\([0-7]{3})/g, (_, octal: string) => String.fromCharCode(parseInt(octal, 8))), "latin1").toString("utf8");
      const parts = relative.split("/");
      const protectedRoot = path.join(f.remote, ...parts.slice(0, parts.indexOf(protectedName) + 1));
      const atProtectedEntry = (line: string) => line.includes(`<${protectedRoot}>`) || line.includes(`<${protectedRoot}/`)
        || line.includes(JSON.stringify(protectedRoot)) || line.includes(`"${protectedRoot}/`)
        || (line.includes(`<${path.dirname(protectedRoot)}>`) && line.includes(JSON.stringify(protectedName)));
      const lines = trace.split("\n").filter(atProtectedEntry);
      const opens = lines.filter(line => /\bopen(?:at2?)?\(/.test(line));
      const stats = lines.filter(line => /\b(?:newfstatat|(?:f|l)?stat(?:64)?|fstatat64|statx)\(/.test(line));
      const readlinks = lines.filter(line => /\breadlink(?:at)?\(/.test(line));
      const descents = lines.filter(line => /\bgetdents(?:64)?\(/.test(line));
      const reads = trace.split("\n").filter(line => /\b(?:read|readv|pread64)\(/.test(line) && line.includes(sensitive));
      const after = await held.stat();
      await fs.writeFile(`${prefix}.json`, JSON.stringify({ relative, placement, kind, stopped: error instanceof Error,
        error: error instanceof Error ? error.message : null, mode: prepared?.mode ?? null,
        verifierCommands, protectedRoot, protectedOpens: opens.length, protectedStats: stats.length,
        protectedReadlinks: readlinks.length, protectedDescents: descents.length, sensitiveReads: reads.length,
        protectedAccesses: [...opens, ...stats, ...readlinks, ...descents],
        beforeLinks: before.nlink, afterLinks: after.nlink,
        uploadCommands: f.commands.filter(command => command.command !== "/usr/bin/env").length,
        admissionEvents: f.events.filter(event => event.eventType === "run.workspace.seed_admission").length }, null, 2), { mode: 0o600 });
      expect.soft(opens, "protected root must never be opened/entered").toEqual([]);
      expect.soft(stats, "protected root must never be statted").toEqual([]);
      expect.soft(readlinks, "protected root must never be readlinked").toEqual([]);
      expect.soft(descents, "protected root must never be enumerated").toEqual([]);
      expect.soft(verifierCommands).toBe(placement === "selected" ? 0 : 1);
      if (placement === "selected") expect.soft(error).toMatchObject({ message: "native_workspace_seed_expectation_invalid" });
      expect.soft(reads, "sensitive bytes must never be read").toEqual([]);
      expect.soft(after.nlink, "the held original must never be unlinked").toBe(before.nlink);
      expect.soft(error).toBeInstanceOf(Error);
      expect.soft(prepared).toBeUndefined();
      expect.soft(f.commands.every(command => command.command === "/usr/bin/env")).toBe(true);
      expect.soft(f.events.some(event => event.eventType === "run.workspace.seed_admission" || event.eventType === "run.startup.reuse")).toBe(false);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect.soft(run.runnerProfileJson).not.toHaveProperty("nativeWorkspaceSync");
      await f.invariant();
    } finally { await held.close(); await prepared?.cleanup(); }
  });
  it.each(["root-link", "runtime-link", "scratch-link", "runtime-session", "timeout", "error", "malformed", "cancel", "upload", "missing-interpreter", "shell-profile", "loader-influence", "lease-revoked", "policy-revoked", "project-revoked"])("stops %s without false admission or conversation/lease effects", async fault => {
    const f = await fixture(); const outside = path.join(f.root, "outside"); await fs.mkdir(outside); const sentinel = path.join(outside, "sentinel"); await fs.writeFile(sentinel, "outside");
    if (fault === "root-link") { await fs.rm(f.remote, { recursive: true }); await fs.symlink(outside, f.remote); }
    if (fault === "runtime-link") await fs.symlink(outside, path.join(f.remote, ".paperclip-runtime"));
    if (fault === "scratch-link") await fs.symlink(outside, path.join(f.remote, ".paperclip-upload-old"));
    if (fault === "runtime-session") { await fs.mkdir(path.join(f.remote, ".paperclip-runtime")); await fs.writeFile(path.join(f.remote, ".paperclip-runtime", "session"), "do not touch"); }
    if (["timeout", "error", "malformed", "upload", "missing-interpreter", "shell-profile", "loader-influence"].includes(fault)) f.fault(fault as Parameters<typeof f.fault>[0]);
    if (fault === "shell-profile") await fs.writeFile(path.join(f.root, "inherited-profile"), "printf 'inherited profile banner\\n'\n");
    if (fault === "cancel") f.beforeVerify(async () => { await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, f.runId)); });
    if (fault === "lease-revoked") f.beforeVerify(() => f.revokeReceipt());
    if (fault === "policy-revoked") f.beforeVerify(async () => { await fs.rm(path.join(nativeWorkspaceSyncStateRoot(), SEED_REGISTRY_NAME)); });
    if (fault === "project-revoked") f.beforeVerify(async () => { await f.dropProject(); });
    if (fault === "upload") await fs.writeFile(path.join(f.remote, "work.txt"), "force mismatch");
    const before = await fs.stat(sentinel); await expect(f.prepare()).rejects.toThrow();
    expect(f.events.some(event => event.eventType === "run.workspace.seed_admission" || event.eventType === "run.startup.reuse")).toBe(false);
    if (fault !== "upload") expect(f.commands.every(command => command.command === "/usr/bin/env")).toBe(true);
    const after = await fs.stat(sentinel); expect(after.atimeMs).toBe(before.atimeMs); expect(after.mtimeMs).toBe(before.mtimeMs); expect(await fs.readFile(sentinel, "utf8")).toBe("outside");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)); expect(run.runnerProfileJson).not.toHaveProperty("nativeWorkspaceSync"); await f.invariant();
  });
});
