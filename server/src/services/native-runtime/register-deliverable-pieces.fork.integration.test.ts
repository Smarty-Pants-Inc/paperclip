// test-budget:allow-standalone-db: register_deliverable writes the attachment, work product, comment and receipt; the refusals must leave
// none of them, which needs the real rows and the real object store. The owning suites are upstream-mirrored files fork cases do not enter.
import { spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { appendFile, mkdir, mkdtemp, readdir, realpath, rename, rm, stat, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { buffer } from "node:stream/consumers";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { agents, assets, companies, createDb, heartbeatRuns, issueAttachments, issueComments, issues, issueWorkProducts } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { readVerifiedRemoteWorkspaceFile } from "./remote-deliverable-file.js";

// An agent in a remote sandbox hands in a file with register_deliverable. The sandbox host is the outside party: this one runs each
// command for real in the workspace and, like a real provider, refuses a command whose output is longer than 8,388,608 characters.
const OUTPUT_LIMIT_CHARS = 8_388_608;
const MIB = 1024 * 1024;
const CODE = "paperclip_runner_file_handoff_";

type Command = Parameters<CommandManagedRuntimeRunner["execute"]>[0];
type Result = Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>;

describe.skipIf(process.platform !== "linux")("register_deliverable from a sandbox that bounds command output", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string;
  let workspaceRoot: string;
  let storageRoot: string;
  let storage: ReturnType<typeof createStorageService>;
  let task: { companyId: string; agentId: string; issueId: string; runId: string };
  let commands: number;
  /** What the outside world does right before the given command (1-based) runs. */
  let beforeCommand: (command: number) => Promise<void>;
  /** What the host makes of the given command's (1-based) result. */
  let hostAnswer: (command: number, result: Result, timeoutMs: number) => Result | Promise<Result>;

  const runInSandbox = async (input: Command): Promise<Result> => {
    const command = ++commands;
    await beforeCommand(command);
    const startedAt = new Date().toISOString();
    const child = spawn(input.command === "node" ? process.execPath : input.command, input.args ?? [], {
      cwd: input.cwd, env: { ...process.env, ...input.env }, stdio: ["ignore", "pipe", "pipe"], timeout: input.timeoutMs,
    });
    const exited = new Promise<number | null>((resolve, reject) => { child.once("error", reject); child.once("close", resolve); });
    const [stdout, stderr, exitCode] = await Promise.all([buffer(child.stdout), buffer(child.stderr), exited]);
    if (stdout.length > OUTPUT_LIMIT_CHARS) throw new Error("sandbox host: command output incomplete");
    return hostAnswer(command, { pid: child.pid ?? null, startedAt, exitCode, signal: child.signalCode, timedOut: child.killed,
      stdout: stdout.toString("utf8"), stderr: stderr.toString("utf8") }, input.timeoutMs!);
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("register-deliverable-pieces-");
    db = createDb(temporary.connectionString);
    root = await realpath(await mkdtemp(join(tmpdir(), "register-deliverable-pieces-")));
  }, 120_000);
  afterAll(async () => {
    await temporary?.cleanup();
    if (root) await rm(root, { recursive: true, force: true });
  });

  beforeEach(async () => {
    task = { companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID(), runId: randomUUID() };
    const { companyId, agentId, issueId, runId } = task;
    const issuePrefix = `P${companyId.slice(0, 8).toUpperCase()}`;
    await db.insert(companies).values({ id: companyId, name: "Sandbox files", issuePrefix });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, identifier: `${issuePrefix}-1`, title: "Hand in the archive", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, status: "running", runtimeMode: "native", contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    workspaceRoot = join(root, issueId, "workspace");
    storageRoot = join(root, issueId, "storage");
    await mkdir(workspaceRoot, { recursive: true });
    await mkdir(storageRoot);
    storage = createStorageService(createLocalDiskStorageProvider(storageRoot));
    commands = 0;
    beforeCommand = async () => {};
    hostAnswer = (_command, result) => result;
  });

  const filePath = () => join(workspaceRoot, "archive.zip");
  const authority = () => new PaperclipRunnerToolAuthority(db, { ...task, workspaceRoot, executionTargetKind: "remote", storage,
    readRemoteWorkspaceFile: file => readVerifiedRemoteWorkspaceFile({ runner: { execute: runInSandbox }, workspaceRoot, ...file }) });
  const handIn = (body: Buffer) => authority().execute({ tool: "register_deliverable", callId: randomUUID(), arguments: {
    idempotencyKey: "archive", filename: "archive.zip", contentType: "application/zip", contentRef: "archive.zip",
    byteSize: body.length, sha256: createHash("sha256").update(body).digest("hex"), title: "Archive",
  } }) as Promise<{ attachmentId: string }>;
  const refusal = async (body: Buffer) => {
    const error = await handIn(body).then(() => null, (reason: unknown) => reason);
    expect(error).toBeInstanceOf(Error);
    return (error as Error).message;
  };

  async function expectWhole(body: Buffer, attachmentId: string) {
    const [stored] = await db.select({ byteSize: assets.byteSize, sha256: assets.sha256, objectKey: assets.objectKey })
      .from(issueAttachments).innerJoin(assets, eq(assets.id, issueAttachments.assetId)).where(eq(issueAttachments.id, attachmentId));
    expect(stored).toMatchObject({ byteSize: body.length, sha256: createHash("sha256").update(body).digest("hex") });
    const object = await storage.getObject(task.companyId, stored!.objectKey);
    expect((await buffer(object.stream)).equals(body)).toBe(true);
  }
  async function expectNothingStored() {
    expect(await db.select().from(assets).where(eq(assets.companyId, task.companyId))).toEqual([]);
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.companyId, task.companyId))).toEqual([]);
    expect(await db.select().from(issueWorkProducts).where(eq(issueWorkProducts.companyId, task.companyId))).toEqual([]);
    expect(await db.select().from(issueComments).where(eq(issueComments.companyId, task.companyId))).toEqual([]);
    const files = (await readdir(storageRoot, { recursive: true, withFileTypes: true })).filter(entry => entry.isFile());
    expect(files).toEqual([]);
  }

  it.each([
    { name: "a small file", byteSize: 21 },
    { name: "6 MiB, the most one command could carry", byteSize: 6 * MIB },
    { name: "7,322,491 bytes", byteSize: 7_322_491 },
    { name: "exactly 10 MiB", byteSize: 10 * MIB },
  ])("stores $name whole", async ({ byteSize }) => {
    const body = randomBytes(byteSize);
    await writeFile(filePath(), body);
    await expectWhole(body, (await handIn(body)).attachmentId);
    expect(commands).toBe(Math.ceil(byteSize / (2 * MIB)));
  });

  it.each(["repeats the first reply", "changes the identity in the second reply"])("refuses a host that %s", async mode => {
    // A replay has the right length and whole-file digest, even at the wrong offset.
    const half = randomBytes(2 * MIB);
    const body = Buffer.concat([half, half]);
    await writeFile(filePath(), body);
    let first: Result;
    hostAnswer = (command, result) => {
      if (command === 1) {
        first = result;
        return result;
      }
      if (mode === "repeats the first reply") return first;
      // Change only the final digit of ctime, preserving the header format and bytes.
      return { ...result, stdout: result.stdout.replace(/\d(?=\n)/u, digit => digit === "0" ? "1" : "0") };
    };
    expect(await refusal(body)).toContain(`${CODE}remote_read_failed:`);
    expect(commands).toBe(2);
    await expectNothingStored();
  });

  it("stops waiting for a late successful final reply even if the host grants extra RPC time", async () => {
    const body = randomBytes(4 * MIB);
    await writeFile(filePath(), body);
    const release = new AbortController();
    let held = false;
    let delivered = false;
    hostAnswer = async (command, result, timeoutMs) => {
      if (command === 2 && result.exitCode === 0 && !result.timedOut) {
        held = true;
        // Hold the real success until the caller stops waiting or the host's RPC deadline expires.
        // test-budget:allow-sleep: exercise the real command deadline, not a host-reported timeout.
        const rpcDeadline = AbortSignal.timeout(timeoutMs + 30_000);
        await once(AbortSignal.any([release.signal, rpcDeadline]), "abort");
        delivered = true;
      }
      return result;
    };
    try {
      expect(await refusal(body)).toContain(`${CODE}remote_read_timeout:`);
      expect(held).toBe(true);
      expect(delivered).toBe(false);
    } finally {
      release.abort();
    }
    await expectNothingStored();
    expect(delivered).toBe(true);
    expect(commands).toBe(2);
  }, 90_000);

  it("refuses a file above 10 MiB before it runs a command", async () => {
    const body = randomBytes(10 * MIB + 1);
    await writeFile(filePath(), body);
    expect(await refusal(body)).toBe(`${CODE}size_denied`);
    expect(commands).toBe(0);
    await expectNothingStored();
  });

  it.each([
    { name: "is rewritten with the same size and modification time", change: async (body: Buffer) => {
      const { atime, mtime } = await stat(filePath());
      await writeFile(filePath(), randomBytes(body.length));
      await utimes(filePath(), atime, mtime);
    } },
    { name: "is replaced by another file of the same size", change: async (body: Buffer) => {
      await writeFile(`${filePath()}.new`, randomBytes(body.length));
      await rename(`${filePath()}.new`, filePath());
    } },
    { name: "grows", change: async () => { await appendFile(filePath(), "more"); } },
  ])("refuses a file that $name between two pieces", async ({ change }) => {
    const body = randomBytes(7_322_491);
    await writeFile(filePath(), body);
    beforeCommand = async command => { if (command === 2) await change(body); };
    expect(await refusal(body)).toBe(`${CODE}file_changed`);
    expect(commands).toBe(2);
    await expectNothingStored();
  });

  it.each([
    { name: "fails at the host", answer: (): Result => { throw new Error("/private/host/details"); },
      reason: `${CODE}remote_read_failed: The execution host could not send part 3 of 4 of the file. Retry the call.` },
    { name: "exits with an error", answer: (result: Result): Result => ({ ...result, exitCode: 1, stdout: "", stderr: "/private/host/details" }),
      reason: `${CODE}remote_read_failed: The execution host could not read part 3 of 4 of the file. Retry the call.` },
    { name: "runs out of time", answer: (result: Result): Result => ({ ...result, exitCode: null, timedOut: true, stdout: "" }),
      reason: `${CODE}remote_read_timeout: The execution host did not send part 3 of 4 of the file in time. Retry the call.` },
    { name: "comes back short", answer: (result: Result): Result => ({ ...result, stdout: result.stdout.slice(0, -4) }),
      reason: `${CODE}remote_read_failed: The execution host sent part 3 of 4 of the file incomplete or damaged. Retry the call.` },
    { name: "comes back empty", answer: (result: Result): Result => ({ ...result, stdout: "" }),
      reason: `${CODE}remote_read_failed: The execution host sent part 3 of 4 of the file incomplete or damaged. Retry the call.` },
  ])("names the piece that $name, stores nothing, and takes the same call again", async ({ answer, reason }) => {
    const body = randomBytes(7_322_491);
    await writeFile(filePath(), body);
    hostAnswer = (command, result) => command === 3 ? answer(result) : result;
    expect(await refusal(body)).toBe(reason);
    expect(commands).toBe(3);
    await expectNothingStored();

    hostAnswer = (_command, result) => result;
    await expectWhole(body, (await handIn(body)).attachmentId);
  });
});
