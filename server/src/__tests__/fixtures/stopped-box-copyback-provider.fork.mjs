import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { cp, mkdir } from "node:fs/promises";
import path from "node:path";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// Deterministic fake stopped-box provider package for the copy-back re-stop
// integration test. It runs as a real plugin worker child process through the
// real PluginWorkerManager, and records its box state and call counts in the
// test's private state directory.
const stateDir = process.env.STOPPED_BOX_PROVIDER_STATE_DIR;
if (!stateDir) throw new Error("STOPPED_BOX_PROVIDER_STATE_DIR is required");
const statePath = path.join(stateDir, "state.json");
const controlPath = path.join(stateDir, "control.json");

function defaultState() {
  return { state: "stopped", resumeCalls: 0, stopCalls: 0, releaseCalls: 0, acquireCalls: 0 };
}

function readState() {
  try {
    return { ...defaultState(), ...JSON.parse(readFileSync(statePath, "utf8")) };
  } catch {
    return defaultState();
  }
}

function writeState(state) {
  mkdirSync(stateDir, { recursive: true });
  writeFileSync(statePath, JSON.stringify(state));
}

function updateState(update) {
  const state = readState();
  update(state);
  writeState(state);
}

function rejectStops() {
  try {
    return JSON.parse(readFileSync(controlPath, "utf8")).rejectStops === true;
  } catch {
    return false;
  }
}

function runProviderCommand(command, args, options) {
  return new Promise(resolve => {
    const child = execFile(command, args, {
      cwd: options.cwd ?? "/",
      env: { ...process.env, ...options.env },
      timeout: options.timeoutMs ?? 30_000,
      maxBuffer: 16 * 1024 * 1024,
    }, (error, stdout, stderr) => resolve({
      exitCode: error ? (typeof error.code === "number" ? error.code : 1) : 0,
      signal: error?.signal ?? null,
      timedOut: error?.killed ?? false,
      stdout,
      stderr,
    }));
    child.stdin?.on("error", () => {});
    child.stdin?.end(options.stdin ?? "");
  });
}

async function runSyncOperations(operations) {
  for (const operation of operations) {
    for (const file of operation.files) {
      await mkdir(path.dirname(file.targetPath), { recursive: true });
      await cp(file.sourcePath, file.targetPath, { recursive: true, dereference: false, force: true });
    }
    for (const postUpload of operation.postUploadCommands ?? []) {
      if (!postUpload?.command) continue;
      const result = await runProviderCommand("/bin/sh", ["-c", postUpload.command], {
        cwd: postUpload.cwd,
        timeoutMs: postUpload.timeoutMs,
      });
      if (result.timedOut || result.exitCode !== 0) {
        throw new Error(`fake provider post-upload command failed: ${result.stderr}`);
      }
    }
  }
  return { operations: operations.map(operation => ({
    operationId: operation.operationId,
    filesTransferred: operation.files.length,
    bytesTransferred: 0,
  })) };
}

runWorker(definePlugin({
  async setup() {},
  async onEnvironmentResumeLease(params) {
    updateState(state => { state.resumeCalls += 1; state.state = "active"; });
    return { providerLeaseId: params.providerLeaseId, metadata: params.leaseMetadata ?? {} };
  },
  async onEnvironmentStopLease(params) {
    updateState(state => { state.stopCalls += 1; });
    if (rejectStops()) throw new Error("provider stop unavailable");
    if (!params.providerLeaseId) throw new Error("provider stop requires the exact allocation");
    updateState(state => { state.state = "stopped"; });
    return { providerLeaseId: params.providerLeaseId, state: "stopped" };
  },
  async onEnvironmentReleaseLease(params) {
    updateState(state => {
      state.releaseCalls += 1;
      if (params.providerLeaseId) state.state = "stopped";
    });
    if (!params.providerLeaseId) return;
    return { providerLeaseId: params.providerLeaseId, state: "stopped" };
  },
  async onEnvironmentDestroyLease(params) {
    if (!params.providerLeaseId) return;
    updateState(state => { state.state = "destroyed"; });
    return { providerLeaseId: params.providerLeaseId, state: "destroyed" };
  },
  async onEnvironmentInspectLease(params) {
    return { providerLeaseId: params.providerLeaseId, state: readState().state };
  },
  async onEnvironmentAcquireLease(params) {
    const providerLeaseId = randomUUID();
    updateState(state => {
      state.acquireCalls += 1;
      state.state = "active";
      if (process.env.STOPPED_BOX_LOSE_SECOND_REPLY === "true") (state.allocations ??= []).push(providerLeaseId);
    });
    // The provider allocated the box, but the caller never received its ID.
    if (process.env.STOPPED_BOX_LOSE_SECOND_REPLY === "true" && readState().acquireCalls === 2) {
      throw new Error("allocation result unconfirmed");
    }
    return { providerLeaseId, expiresAt: params.requestedExpiresAt, metadata: { ...params.config, remoteCwd: "/workspace" } };
  },
  async onEnvironmentExecute(params) {
    return await runProviderCommand(params.command, params.args ?? [], {
      cwd: params.cwd ?? "/",
      env: params.env ?? {},
      timeoutMs: params.timeoutMs,
      stdin: params.stdin,
    });
  },
  async onEnvironmentSyncIn(params) { return await runSyncOperations(params.operations); },
  async onEnvironmentSyncOut(params) { return await runSyncOperations(params.operations); },
}), import.meta.url);
