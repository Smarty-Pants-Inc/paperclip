// Fork: a same-session continuation must accept an existing suspended epoch
// archive only when that archive is provably not older than the live Runner
// state, and it must never delete either copy of the Runner state.
import { spawnSync } from "node:child_process";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { createHash } from "node:crypto";
import { lstat, mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  archiveRemoteRunnerAuthorityState,
  REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT,
} from "./native-session-executor.js";

type AuthorityIdentity = {
  runId: string;
  normalizedSessionId: string;
  runnerInstanceId: string;
  environmentLeaseId: string;
  turnId: string;
  itemId: string;
};

type StateOptions = {
  lifecycle?: string;
  lastControllerCommandSeq: number;
  size: number;
};

const priorIdentity: AuthorityIdentity = {
  runId: "crashed-pi-run",
  normalizedSessionId: "pi-session-a",
  runnerInstanceId: "runner-a",
  environmentLeaseId: "lease-a",
  turnId: "turn-crashed",
  itemId: "item-crashed",
};

const archiveKeyOf = (identity: AuthorityIdentity) =>
  createHash("sha256").update(JSON.stringify(identity)).digest("hex").slice(0, 24);

const sha12 = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex").slice(0, 12);

function sizedState(base: Record<string, unknown>, size: number): Record<string, unknown> {
  const overhead = Buffer.byteLength(JSON.stringify({ ...base, diagnostics: [""] }));
  const padding = size - overhead;
  if (padding < 0) throw new Error(`state base is larger than ${size} bytes`);
  const state = { ...base, diagnostics: ["x".repeat(padding)] };
  if (Buffer.byteLength(JSON.stringify(state)) !== size) {
    throw new Error(`state did not serialize to ${size} bytes`);
  }
  return state;
}

function runnerState(identity: AuthorityIdentity, options: StateOptions): Record<string, unknown> {
  return sizedState(
    {
      schema: "paperclip.runner.durable.state.v1",
      ...identity,
      lifecycle: options.lifecycle ?? "suspended",
      nextSourceSeq: options.lastControllerCommandSeq + 3,
      ackedSourceSeq: options.lastControllerCommandSeq + 2,
      lastControllerCommandSeq: options.lastControllerCommandSeq,
      compactedThroughControllerSeq: 0,
      reconnectCount: 1,
    },
    options.size,
  );
}

/** A real local shell at the remote runner boundary, so the archive step runs as a process on real files. */
function localShellRunner(withoutNode = false): Pick<CommandManagedRuntimeRunner, "execute"> {
  return {
    execute: async ({ command, args = [], timeoutMs }) => {
      const result = spawnSync(command, args, { encoding: "utf8", timeout: timeoutMs,
        ...(command === "node" && withoutNode ? { env: { PATH: "/no-node-here" } } : {}) });
      if (result.error) throw result.error;
      return {
        exitCode: result.status,
        pid: result.pid,
        startedAt: null,
        signal: result.signal,
        timedOut: result.signal === "SIGTERM" && result.status === null,
        stdout: result.stdout,
        stderr: result.stderr,
      };
    },
  };
}

type BoxLayoutOptions = {
  archiveState?: Record<string, unknown>;
  archiveRaw?: string;
  liveState?: Record<string, unknown>;
};

async function buildBoxLayout(identity: AuthorityIdentity, options: BoxLayoutOptions = {}) {
  const root = await mkdtemp(join(tmpdir(), "paperclip-authority-epochs-"));
  const remoteSessionRoot = join(root, "sessions", "session-hash");
  const remoteStateDirectory = join(remoteSessionRoot, "runner");
  await mkdir(remoteStateDirectory, { recursive: true, mode: 0o700 });
  const targetKey = archiveKeyOf(identity);
  const sizes = [72_195, 11_862, 21_309, 49_189];
  const identities: AuthorityIdentity[] = [
    identity,
    { ...identity, runId: "older-run-1" },
    { ...identity, runId: "older-run-2" },
    { ...identity, runId: "older-run-3" },
  ];
  const epochPaths: string[] = [];
  for (let index = 0; index < identities.length; index += 1) {
    const epochIdentity = identities[index]!;
    const key = index === 0 ? targetKey : archiveKeyOf(epochIdentity);
    const directory = join(remoteSessionRoot, "authority-epochs", `epoch-${key}`);
    await mkdir(directory, { recursive: true, mode: 0o700 });
    const contents = index === 0 && options.archiveRaw !== undefined
      ? options.archiveRaw
      : JSON.stringify(
          index === 0 && options.archiveState
            ? options.archiveState
            : runnerState(epochIdentity, { lastControllerCommandSeq: 12, size: sizes[index]! }),
        );
    const path = join(directory, "runner-state.json");
    await writeFile(path, contents, { mode: 0o600 });
    epochPaths.push(path);
  }
  const livePath = join(remoteStateDirectory, "runner-state.json");
  const live = options.liveState ?? runnerState(identity, { lastControllerCommandSeq: 9, size: 3_125 });
  await writeFile(livePath, JSON.stringify(live), { mode: 0o600 });
  const archiveDirectory = join(remoteSessionRoot, "authority-epochs", `epoch-${targetKey}`);
  return {
    root,
    remoteSessionRoot,
    remoteStateDirectory,
    targetKey,
    livePath,
    live,
    archiveDirectory,
    archivePath: join(archiveDirectory, "runner-state.json"),
    epochPaths,
  };
}

type Layout = Awaited<ReturnType<typeof buildBoxLayout>>;

async function invokeArchiveStep(layout: Layout, withoutNode = false) {
  return archiveRemoteRunnerAuthorityState({
    runner: localShellRunner(withoutNode),
    remoteStateDirectory: layout.remoteStateDirectory,
    remoteSessionRoot: layout.remoteSessionRoot,
    archiveKey: layout.targetKey,
    priorIdentity,
  });
}

describe("launch.prepare remote authority epoch archive", () => {
  it("continues when four suspended epochs exist and the smaller live state differs but the archive is not older", async () => {
    const layout = await buildBoxLayout(priorIdentity);
    try {
      const before = await Promise.all(layout.epochPaths.map(path => readFile(path)));
      const liveBytes = await readFile(layout.livePath);
      const archivedBytes = before[0]!;
      const archived = await invokeArchiveStep(layout);
      expect(archived).toEqual(JSON.parse(archivedBytes.toString("utf8")));
      // The archive is the newer authority and stays byte-for-byte unchanged.
      expect(await readFile(layout.archivePath)).toEqual(archivedBytes);
      // The live copy is not deleted: it is moved beside the archive by content hash with mode 0600.
      await expect(lstat(layout.livePath)).rejects.toMatchObject({ code: "ENOENT" });
      const aside = join(layout.archiveDirectory, `runner-state.${sha12(liveBytes)}.json`);
      expect(await readFile(aside)).toEqual(liveBytes);
      expect((await lstat(aside)).mode & 0o777).toBe(0o600);
      expect((await readdir(layout.archiveDirectory)).sort()).toEqual(
        [`runner-state.${sha12(liveBytes)}.json`, "runner-state.json"].sort(),
      );
      // The other three suspended epochs are untouched.
      for (let index = 1; index < layout.epochPaths.length; index += 1) {
        expect(await readFile(layout.epochPaths[index]!)).toEqual(before[index]!);
      }
    } finally {
      await rm(layout.root, { recursive: true, force: true });
    }
  }, 60_000);

  it("makes a live copy that is newer by the monotonic field the authority and keeps the old archive bytes beside it", async () => {
    const oldArchive = runnerState(priorIdentity, { lastControllerCommandSeq: 9, size: 72_195 });
    const newerLive = runnerState(priorIdentity, { lastControllerCommandSeq: 12, size: 3_125 });
    const layout = await buildBoxLayout(priorIdentity, { archiveState: oldArchive, liveState: newerLive });
    try {
      const archivedBytes = Buffer.from(JSON.stringify(oldArchive));
      const liveBytes = Buffer.from(JSON.stringify(newerLive));
      const authority = await invokeArchiveStep(layout);
      expect(authority).toEqual(newerLive);
      await expect(lstat(layout.livePath)).rejects.toMatchObject({ code: "ENOENT" });
      // The live copy becomes the archive authority, and the old archive bytes stay beside it.
      expect(await readFile(layout.archivePath)).toEqual(liveBytes);
      const oldAside = join(layout.archiveDirectory, `runner-state.${sha12(archivedBytes)}.json`);
      expect(await readFile(oldAside)).toEqual(archivedBytes);
      expect((await lstat(oldAside)).mode & 0o777).toBe(0o600);
      expect((await lstat(layout.archivePath)).mode & 0o777).toBe(0o600);
      expect((await readdir(layout.archiveDirectory)).sort()).toEqual(
        [`runner-state.${sha12(archivedBytes)}.json`, "runner-state.json"].sort(),
      );
    } finally {
      await rm(layout.root, { recursive: true, force: true });
    }
  }, 60_000);

  it("keeps today's path when the archive equals the live copy", async () => {
    const same = runnerState(priorIdentity, { lastControllerCommandSeq: 12, size: 3_125 });
    const layout = await buildBoxLayout(priorIdentity, { archiveState: same, liveState: same });
    try {
      const bytes = Buffer.from(JSON.stringify(same));
      const result = await invokeArchiveStep(layout);
      expect(result).toEqual(same);
      await expect(lstat(layout.livePath)).rejects.toMatchObject({ code: "ENOENT" });
      expect(await readFile(layout.archivePath)).toEqual(bytes);
      expect(await readdir(layout.archiveDirectory)).toEqual(["runner-state.json"]);
    } finally {
      await rm(layout.root, { recursive: true, force: true });
    }
  }, 60_000);

  it.each([
    ["missing Node", () => ({})],
    ["missing sequence", () => {
      const liveState = runnerState(priorIdentity, { lastControllerCommandSeq: 9, size: 3_125 });
      delete liveState.lastControllerCommandSeq;
      return { liveState };
    }],
    ["foreign identity", () => {
      const foreign = { ...priorIdentity, runId: "foreign-run" };
      return { archiveState: runnerState(foreign, { lastControllerCommandSeq: 12, size: 72_195 }) };
    }],
    ["foreign lease", () => {
      const foreign = { ...priorIdentity, environmentLeaseId: "foreign-lease" };
      return { archiveState: runnerState(foreign, { lastControllerCommandSeq: 12, size: 72_195 }) };
    }],
    ["corrupt archive", () => {
      const complete = JSON.stringify(runnerState(priorIdentity, { lastControllerCommandSeq: 12, size: 72_195 }));
      return { archiveRaw: complete.slice(0, 40) };
    }],
    ["non-suspended archive", () => ({
      archiveState: runnerState(priorIdentity, { lifecycle: "ready", lastControllerCommandSeq: 12, size: 72_195 }),
    })],
    ["equal monotonic field with different bytes", () => ({
      archiveState: runnerState(priorIdentity, { lastControllerCommandSeq: 9, size: 72_195 }),
      liveState: runnerState(priorIdentity, { lastControllerCommandSeq: 9, size: 3_125 }),
    })],
  ] as const)("fails closed and preserves both files for %s", async (name, makeOptions) => {
    const layout = await buildBoxLayout(priorIdentity, makeOptions());
    try {
      const liveBefore = await readFile(layout.livePath);
      const archiveBefore = await readFile(layout.archivePath);
      await expect(invokeArchiveStep(layout, name === "missing Node")).rejects.toThrow("runner_remote_authority_archive_failed");
      expect(await readFile(layout.livePath)).toEqual(liveBefore);
      expect(await readFile(layout.archivePath)).toEqual(archiveBefore);
      expect(await readdir(layout.archiveDirectory)).toEqual(["runner-state.json"]);
    } finally {
      await rm(layout.root, { recursive: true, force: true });
    }
  }, 60_000);

  it("keeps the existing equal-copy script contract unchanged", async () => {
    const root = await mkdtemp(join(tmpdir(), "paperclip-authority-script-"));
    try {
      const source = join(root, "runner", "runner-state.json");
      const archiveDirectory = join(root, "authority-epochs", `epoch-${"b".repeat(24)}`);
      const target = join(archiveDirectory, "runner-state.json");
      const bytes = JSON.stringify(runnerState(priorIdentity, { lastControllerCommandSeq: 12, size: 3_125 }));
      await mkdir(join(root, "runner"), { recursive: true });
      await mkdir(archiveDirectory, { recursive: true, mode: 0o700 });
      await writeFile(source, bytes);
      await writeFile(target, bytes);
      const result = spawnSync("sh", ["-c", REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT,
        "paperclip-runner-authority-archive", source, archiveDirectory, target], { encoding: "utf8" });
      expect(result.status).toBe(0);
      await expect(lstat(source)).rejects.toMatchObject({ code: "ENOENT" });
      expect(await readFile(target, "utf8")).toBe(bytes);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }, 60_000);
});
