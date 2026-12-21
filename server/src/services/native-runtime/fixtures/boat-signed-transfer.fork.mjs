import { execFile } from "node:child_process";
import { mkdir, mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { promisify } from "node:util";
import { definePlugin, recordEnvironmentSyncError, runWorker } from "@paperclipai/plugin-sdk";

const execFileAsync = promisify(execFile);
const NO_STATUS_MARKER = "BOAT-REFUSAL-NO-STATUS";

async function archiveMapping(mapping, archivePath) {
  const args = mapping.kind === "directory"
    ? ["-czf", archivePath, "-C", mapping.sourcePath, "."]
    : ["-czf", archivePath, "-C", dirname(mapping.sourcePath), basename(mapping.sourcePath)];
  await execFileAsync("tar", args, { maxBuffer: 64 * 1024 * 1024 });
}

async function extractMapping(archivePath, mapping) {
  if (mapping.kind === "directory") {
    await mkdir(mapping.targetPath, { recursive: true, mode: mapping.mode ?? 0o700 });
    await execFileAsync("tar", ["-xzf", archivePath, "-C", mapping.targetPath], { maxBuffer: 64 * 1024 * 1024 });
    return;
  }
  const parent = dirname(mapping.targetPath);
  await mkdir(parent, { recursive: true, mode: 0o700 });
  const sourceName = basename(mapping.sourcePath);
  const targetName = basename(mapping.targetPath);
  if (sourceName === targetName) {
    await execFileAsync("tar", ["-xzf", archivePath, "-C", parent, sourceName], { maxBuffer: 64 * 1024 * 1024 });
    return;
  }
  const scratch = await mkdtemp(join(tmpdir(), "boat-extract-"));
  try {
    await execFileAsync("tar", ["-xzf", archivePath, "-C", scratch], { maxBuffer: 64 * 1024 * 1024 });
    await rename(join(scratch, sourceName), mapping.targetPath);
  } finally {
    await rm(scratch, { recursive: true, force: true });
  }
}

function signedRefusal(direction, response, body) {
  const error = new Error(`Boat signed ${direction} failed${body ? `: ${body}` : ""}`);
  // Node HTTP clients expose the numeric response status on the error. The
  // worker SDK captures that structured field as data.diagnostic.httpStatus.
  error.status = response.status;
  const failureKind = response.headers.get("x-transfer-failure-kind");
  if (failureKind) {
    recordEnvironmentSyncError(error, {
      errorCode: "unknown",
      httpStatus: response.status,
      ...(failureKind === "download_missing" ? { transferFailureKind: failureKind } : {}),
    });
  }
  return error;
}

async function transfer(params, direction) {
  const base = String(params.config.signedUrlBase);
  const results = [];
  for (const operation of params.operations) {
    let bytes = 0;
    for (const mapping of operation.files) {
      const scratch = await mkdtemp(join(tmpdir(), "boat-signed-transfer-"));
      try {
        const archivePath = join(scratch, "transfer.tgz");
        if (direction === "upload") {
          await archiveMapping(mapping, archivePath);
          const archive = await readFile(archivePath);
          bytes += archive.length;
          const url = new URL(`/signed/upload/${encodeURIComponent(operation.operationId)}`, base);
          url.searchParams.set("target", mapping.targetPath);
          const response = await fetch(url, { method: "PUT", body: archive });
          const body = await response.text();
          if (body.includes(NO_STATUS_MARKER)) {
            throw new Error(`Boat signed ${direction} failed: provider refused without status`);
          }
          if (!response.ok) throw signedRefusal(direction, response, body);
          await extractMapping(archivePath, mapping);
        } else {
          const url = new URL(`/signed/download/${encodeURIComponent(operation.operationId)}`, base);
          url.searchParams.set("source", mapping.sourcePath);
          const response = await fetch(url, { method: "GET" });
          if (!response.ok) throw signedRefusal(direction, response, await response.text());
          const archive = Buffer.from(await response.arrayBuffer());
          bytes += archive.length;
          await writeFile(archivePath, archive);
          await extractMapping(archivePath, mapping);
        }
      } finally {
        await rm(scratch, { recursive: true, force: true });
      }
    }
    results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: bytes });
  }
  return { operations: results };
}

runWorker(definePlugin({
  async setup() {},
  async onEnvironmentSyncOut(params) { return await transfer(params, "upload"); },
  async onEnvironmentSyncIn(params) { return await transfer(params, "download"); },
  async onEnvironmentExecute(params) {
    const cwd = params.cwd ?? params.lease?.metadata?.remoteCwd ?? params.config.remoteCwd;
    const startedAt = new Date().toISOString();
    try {
      const { stdout, stderr } = await execFileAsync(params.command, params.args ?? [], {
        cwd, env: { PATH: process.env.PATH, HOME: cwd, ...(params.env ?? {}) }, timeout: params.timeoutMs ?? 30_000,
        maxBuffer: 64 * 1024 * 1024,
      });
      return { exitCode: 0, timedOut: false, stdout, stderr, startedAt, pid: null };
    } catch (error) {
      if (error && typeof error === "object" && "code" in error && typeof error.code === "number") {
        return { exitCode: error.code, timedOut: error.killed === true, stdout: String(error.stdout ?? ""),
          stderr: String(error.stderr ?? ""), startedAt, pid: null };
      }
      throw error;
    }
  },
}), import.meta.url);
