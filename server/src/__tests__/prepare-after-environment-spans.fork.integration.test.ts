import { createHash, randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { QUALIFIED_ACPX_PROFILES, QUALIFIED_ACPX_VERSION } from "../vendor/paperclip-runner/index.js";
import { withWorkspacePreparationSpan } from "../services/heartbeat/workspace-preparation.js";
import { createNativeRunTrace, type NativeRunHistoricalSpan } from "../services/native-runtime/native-run-trace.js";
import {
  closedProviderPackCheck,
  runnerStartOutcome,
  createRemoteRunnerProcessLauncher,
  prepareRemoteProviderPackOnTarget,
  resolveRemoteProviderPackSource,
  sha256DirectoryTree,
} from "../services/native-runtime/native-session-executor.js";
import { canonicalProviderPackJson } from "../services/native-runtime/remote-provider-pack-verification.js";
import { redactEventPayload } from "../redaction.js";

const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;

async function writePack(root: string) {
  const files: Record<string, string> = {
    "node_modules/node/bin/node": `#!/bin/sh\nexec '${process.execPath}' "$@"\n`,
    "node_modules/.bin/opencode": "#!/bin/sh\necho 1.18.34\n",
    "node_modules/opencode-ai/bin/opencode.exe": "opencode",
    "node_modules/opencode-ai/package.json": JSON.stringify({ version: "1.18.34" }),
    "node_modules/acpx/package.json": JSON.stringify({ version: QUALIFIED_ACPX_VERSION }),
    "node_modules/@agentclientprotocol/claude-agent-acp/package.json": JSON.stringify({ version: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion }),
    "node_modules/@agentclientprotocol/codex-acp/package.json": JSON.stringify({ version: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion }),
    "pnpm-lock.yaml": "lockfileVersion: '9.0'\n",
    "dist/cli/opencode-app-server-proxy.cjs": "module.exports = 'proxy';\n",
    "dist/cli/acpx-runtime-sidecar.cjs": "module.exports = 'sidecar';\n",
    "dist/providers/grok/launcher.cjs": "module.exports = 'grok';\n",
  };
  for (const [path, content] of Object.entries(files)) {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), content);
  }
  await chmod(join(root, "node_modules/node/bin/node"), 0o755);
  await chmod(join(root, "node_modules/.bin/opencode"), 0o755);
  const artifact = (path: string) => ({ path, sha256: sha(files[path]!) });
  const proxy = artifact("dist/cli/opencode-app-server-proxy.cjs");
  const sidecar = artifact("dist/cli/acpx-runtime-sidecar.cjs");
  const distDigest = sha256DirectoryTree(join(root, "dist"));
  const payload = {
    pins: {
      nodeMinimum: "24.11.0",
      codex: QUALIFIED_ACPX_PROFILES.codex.agentRuntimeVersion,
      opencode: "1.18.34",
      acpx: QUALIFIED_ACPX_VERSION,
      claudeAcp: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion,
      codexAcp: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion,
      grok: QUALIFIED_ACPX_PROFILES.grok.agentRuntimeVersion,
    },
    target: { platform: process.platform, architecture: process.arch },
    runnerSourceRevision: "b".repeat(40),
    distDigest,
    bridgeDigest: `sha256:${createHash("sha256").update(proxy.sha256).update("\n").update(sidecar.sha256).update("\n").update(distDigest).digest("hex")}`,
    acpxProfileDigests: {
      grok: QUALIFIED_ACPX_PROFILES.grok.commandDigest,
      claude: QUALIFIED_ACPX_PROFILES.claude.commandDigest,
      codex: QUALIFIED_ACPX_PROFILES.codex.commandDigest,
    },
    artifacts: {
      grokLauncher: artifact("dist/providers/grok/launcher.cjs"),
      nodeCommand: artifact("node_modules/node/bin/node"),
      productionLock: artifact("pnpm-lock.yaml"),
      opencodeCommand: artifact("node_modules/.bin/opencode"),
      opencodeExecutable: artifact("node_modules/opencode-ai/bin/opencode.exe"),
      opencodeProxy: proxy,
      acpxSidecar: sidecar,
    },
  };
  const manifest = {
    schema: "paperclip-runner/remote-provider-pack/v1",
    digest: sha(canonicalProviderPackJson(payload)),
    payload,
  };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify(manifest));
  return manifest;
}

describe("prepare_after_environment child spans", () => {
  let root: string;
  beforeAll(async () => { root = await mkdtemp(join(tmpdir(), "prepare-after-env-spans-")); });
  afterAll(async () => { await rm(root, { recursive: true, force: true }); });

  it("records bind, recovered files, provider pack verify/transfer and runner start in order", async () => {
    const packRoot = join(root, "pack");
    const manifest = await writePack(packRoot);
    const archiveBytes = Buffer.from("fake provider pack archive");
    await writeFile(`${packRoot}.tar.zst`, archiveBytes);
    await writeFile(`${packRoot}.archive.json`, JSON.stringify({
      schema: "paperclip-runner/provider-pack-archive/v1",
      encoding: "tar+zstd",
      providerPackDigest: manifest.digest,
      sha256: createHash("sha256").update(archiveBytes).digest("hex"),
      bytes: archiveBytes.length,
    }));
    const selected = resolveRemoteProviderPackSource(packRoot);
    const events: Array<{ eventType: string; payload?: Record<string, unknown> }> = [];
    const trace = createNativeRunTrace({
      runId: randomUUID(),
      startedAtMs: Date.now() - 1_000,
      onEvent: async event => { events.push(event as { eventType: string; payload?: Record<string, unknown> }); },
    });
    const now = Date.now();
    await trace.record({
      name: "heartbeat.prepare_after_environment",
      parentName: "task.prepare",
      startedAtMs: now - 10,
      endedAtMs: now,
    });

    const preparationSpans: NativeRunHistoricalSpan[] = [];
    await withWorkspacePreparationSpan(preparationSpans, "workspace.bind_execution_workspace", async () => {});
    await withWorkspacePreparationSpan(preparationSpans, "workspace.recovered_files", async () => {}, {
      fileCount: 2,
    });
    for (const span of preparationSpans) await trace.record(span);

    let transferred = false;
    let launchNonce = "";
    let monitorCalls = 0;
    const workspace = join(root, "workspace");
    const runner: CommandManagedRuntimeRunner = {
      execute: async request => {
        const label = request.args?.[2];
        if (label === "paperclip-runner-launch") {
          launchNonce = request.args?.[4] ?? "";
          return { pid: null, startedAt: null, exitCode: 0, timedOut: false, signal: null, stdout: "", stderr: "" };
        }
        if (label === "paperclip-runner-process-identity") {
          return {
            pid: null, startedAt: null, exitCode: 0, timedOut: false, signal: null, stderr: "",
            stdout: `${launchNonce}\n4321\n2026-09-06T00:00:00Z\nspan-runner\nlinux:abcd-1234:1797149264000\n`,
          };
        }
        if (label === "paperclip-runner-monitor") {
          monitorCalls += 1;
          return { pid: null, startedAt: null, exitCode: monitorCalls === 1 ? 0 : 45, timedOut: false, signal: null, stdout: "", stderr: "" };
        }
        if (request.args?.[0] === "-e" && request.command.includes("node_modules/node/bin/node")) {
          return transferred
            ? { pid: null, startedAt: null, exitCode: 0, timedOut: false, signal: null, stdout: "", stderr: "" }
            : { pid: null, startedAt: null, exitCode: 3, timedOut: false, signal: null, stdout: "\npaperclip-pack-check=manifest_mismatch\n", stderr: "" };
        }
        if (request.command.includes("node_modules/.bin/opencode") && request.args?.[0] === "--version") {
          return { pid: null, startedAt: null, exitCode: 0, timedOut: false, signal: null, stdout: "1.18.34\n", stderr: "" };
        }
        return { pid: null, startedAt: null, exitCode: 0, timedOut: false, signal: null, stdout: "", stderr: "" };
      },
      syncIn: async operations => {
        transferred = true;
        return { operations: operations.map(operation => ({
          operationId: operation.operationId,
          filesTransferred: operation.files.length,
          bytesTransferred: archiveBytes.length,
        })) };
      },
    };
    const prepared = await prepareRemoteProviderPackOnTarget({
      target: { kind: "remote", transport: "sandbox", remoteCwd: workspace, runner } as never,
      runner,
      configuredProviderPackRoot: selected.configuredRoot,
      manifest: selected.manifest,
      trace,
    });
    expect(prepared.source).toBe("uploaded");

    const previousPoll = process.env.PAPERCLIP_REMOTE_RUNNER_PROCESS_POLL_MS;
    process.env.PAPERCLIP_REMOTE_RUNNER_PROCESS_POLL_MS = "5";
    // As on the real path, the launch runs inside the open runner startup span.
    const startupScope = trace.start("runner.session.startup", { parentName: "task.provider_session" });
    try {
      const handle = createRemoteRunnerProcessLauncher({
        target: { kind: "remote", transport: "sandbox", remoteCwd: workspace, environmentId: "env", leaseId: "lease" },
        runner,
        remoteBinary: "/runtime/runnerd",
        processIdentityPath: "/runtime/identity",
        stateDirectory: "/runtime/state",
        diagnosticsDirectory: "/runtime/diagnostics",
        runnerInstanceId: "span-runner",
        requireProcessStartFingerprint: true,
        trace,
      })({ command: "/runtime/runnerd", args: [], cwd: workspace, environment: {} });
      await handle.completion;
    } finally {
      await trace.end(startupScope, { outcome: "ok" });
      if (previousPoll === undefined) delete process.env.PAPERCLIP_REMOTE_RUNNER_PROCESS_POLL_MS;
      else process.env.PAPERCLIP_REMOTE_RUNNER_PROCESS_POLL_MS = previousPoll;
    }
    await trace.finish("ok");

    const spanEvents = events.filter(event => event.eventType === "run.performance.span");
    const names = [
      "workspace.bind_execution_workspace",
      "workspace.recovered_files",
      "provider_pack.verify",
      "provider_pack.transfer",
      "runner.start",
    ];
    const five = spanEvents.filter(event => names.includes(String(event.payload?.span)));
    expect(five.map(event => event.payload?.span)).toEqual(names);
    const parentOf = (span: string) => five.find(event => event.payload?.span === span)!.payload!.parentSpan;
    // Preparation children sit under the preparation span; pack and launch work runs after dispatch, so
    // they stay under their startup parent and never under a span that has already ended.
    expect(parentOf("workspace.bind_execution_workspace")).toBe("heartbeat.prepare_after_environment");
    expect(parentOf("workspace.recovered_files")).toBe("heartbeat.prepare_after_environment");
    expect(parentOf("provider_pack.verify")).not.toBe("heartbeat.prepare_after_environment");
    expect(parentOf("provider_pack.transfer")).not.toBe("heartbeat.prepare_after_environment");
    expect(parentOf("runner.start")).toBe("runner.session.startup");

    const recovered = five.find(event => event.payload?.span === "workspace.recovered_files")!.payload!;
    expect(recovered).toMatchObject({ fileCount: 2 });
    expect(recovered).not.toHaveProperty("bytes");

    const start = five.find(event => event.payload?.span === "runner.start")!.payload!;
    expect(start.outcome).toBe("ok");
    expect(start).not.toHaveProperty("check");

    const verify = five.find(event => event.payload?.span === "provider_pack.verify")!.payload!;
    expect(verify).toMatchObject({ check: "manifest_mismatch", timedOut: false });
    expect(verify.manifestBytes).toBeGreaterThan(0);
    expect(verify.fileCount).toBeGreaterThan(0);

    const transfer = five.find(event => event.payload?.span === "provider_pack.transfer")!.payload!;
    expect(transfer.bytes).toBe(archiveBytes.length);

    const serialized = JSON.stringify(five);
    expect(serialized).not.toContain(packRoot);
    expect(serialized).not.toContain(workspace);
    expect(serialized).not.toContain(root);
  }, 60_000);
});

describe("prepare_after_environment child span names survive redaction (fork)", () => {
  it("keeps the new span names and an ordinary provider hostname", () => {
    for (const span of ["provider_pack.transfer", "workspace.bind_execution_workspace", "workspace.recovered_files", "runner.start"]) {
      const input = {
        schema: "paperclip.run-performance-span.v1",
        span,
        parentSpan: "heartbeat.prepare_after_environment",
        providerHostname: "api.openai.com",
      };
      const sanitized = redactEventPayload(input);
      expect(sanitized).toMatchObject({ schema: input.schema, span, parentSpan: input.parentSpan, providerHostname: "api.openai.com" });
      expect(redactEventPayload(sanitized)).toEqual(sanitized);
    }
  });
});

describe("prepare_after_environment span codes are closed (fork)", () => {
  it("keeps only a fixed leading code of a provider pack check", () => {
    expect(closedProviderPackCheck("manifest_mismatch")).toBe("manifest_mismatch");
    expect(closedProviderPackCheck("manifest_mismatch:secretKey,other")).toBe("manifest_mismatch");
    expect(closedProviderPackCheck("artifact_digest:nodeCommand")).toBe("artifact_digest");
    expect(closedProviderPackCheck("artifact:/home/user/.secret@host")).toBe("artifact");
    expect(closedProviderPackCheck("user@host:/tmp/x")).toBe("unrecognized_check");
    expect(closedProviderPackCheck("../../etc/passwd")).toBe("unrecognized_check");
    expect(closedProviderPackCheck(undefined)).toBe("unrecognized_check");
  });

  it("derives runner.start from the launch receipt", () => {
    expect(runnerStartOutcome({ pid: 1 }, true)).toEqual({ outcome: "ok" });
    expect(runnerStartOutcome(null, true)).toEqual({ outcome: "failed", check: "launch_unconfirmed" });
    expect(runnerStartOutcome(null, false)).toEqual({ outcome: "failed", check: "cancelled_before_dispatch" });
    expect(runnerStartOutcome(undefined, false)).toEqual({ outcome: "failed", check: "cancelled_before_dispatch" });
  });
});
