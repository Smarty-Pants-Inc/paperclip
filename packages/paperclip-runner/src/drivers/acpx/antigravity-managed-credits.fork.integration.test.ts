import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { openAntigravityAcpRuntime } from "./antigravity-acp-runtime.js";
import { ANTIGRAVITY_RUNTIME_VERSION } from "./generated-profiles.js";
import type { VerifiedAcpxCommandLease, VerifiedAcpxInstallation } from "./installation-integrity.js";
import { AcpxRuntimeHost, type AcpxRuntimeHostDependencies } from "./runtime-host.js";
import { prepareAcpxRuntimeSandbox } from "./runtime-sandbox.js";

// The real Runner host, real sandbox preparation, and real Antigravity ACP
// runtime drive an isolated managed-connection home. Only the pinned CLI
// process is replaced by a real child process that speaks the ACP handshake
// and records the credits settings it observes under its own GEMINI_HOME.

const MODEL = "gemini-3.8-flash-low";
const roots: string[] = [];

afterEach(async () => {
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })));
});

const managedCredential = {
  client_id: "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com",
  client_secret: "fixture-client-secret",
  refresh_token: "fixture-refresh-token",
  token_uri: "https://oauth2.googleapis.com/token",
  scopes: [
    "https://www.googleapis.com/auth/cloud-platform",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/aicode",
  ],
};

function fakeAgyScript(version: string): string {
  return `#!${process.execPath}
const fs = require("node:fs");
const path = require("node:path");
const readline = require("node:readline");
const home = process.env.GEMINI_HOME;
const cliSettings = JSON.parse(fs.readFileSync(path.join(home, "antigravity-cli", "settings.json"), "utf8"));
const config = JSON.parse(fs.readFileSync(path.join(home, "config", "config.json"), "utf8"));
fs.appendFileSync(path.join(home, "launch-record.jsonl"), JSON.stringify({
  useG1Credits: cliSettings.useG1Credits,
  useAiCredits: config.userSettings && config.userSettings.useAiCredits,
}) + "\\n");
const reply = (id, result) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, result }) + "\\n");
const input = readline.createInterface({ input: process.stdin });
input.on("line", line => {
  const message = JSON.parse(line);
  if (message.method === "initialize") {
    return reply(message.id, {
      agentInfo: { name: "Antigravity ACP Server", version: ${JSON.stringify(version)} },
      agentCapabilities: { _meta: { antigravity: { systemPrompt: { append: true } } } },
    });
  }
  if (message.method === "session/new") {
    return reply(message.id, {
      sessionId: "fixture-managed-session",
      models: { currentModelId: ${JSON.stringify(MODEL)}, availableModels: [{ modelId: ${JSON.stringify(MODEL)} }] },
    });
  }
  if (message.method === "session/prompt" && typeof message.id === "number") {
    return reply(message.id, { stopReason: "end_turn" });
  }
});
input.on("close", () => process.exit(0));
process.stdin.on("error", () => process.exit(0));
`;
}

async function openManagedHost(paperclipFacts: unknown): Promise<{
  home: string;
  launches: Array<{ useG1Credits: unknown; useAiCredits: unknown }>;
  host: AcpxRuntimeHost;
}> {
  const root = await realpath(await mkdtemp(join(tmpdir(), "antigravity-managed-credits-")));
  roots.push(root);
  const runtimeDirectory = join(root, "runtime");
  const workingDirectory = join(root, "workspace");
  await Promise.all([mkdir(runtimeDirectory), mkdir(workingDirectory)]);
  const cliPath = join(root, "agy.cjs");
  await writeFile(cliPath, fakeAgyScript(ANTIGRAVITY_RUNTIME_VERSION), { mode: 0o700 });
  let home = "";
  const command: VerifiedAcpxCommandLease = {
    spawn(_args, options = {}) {
      return spawn(process.execPath, [cliPath], {
        cwd: options.cwd,
        env: options.env,
        stdio: ["pipe", "pipe", "pipe"],
        detached: true,
      }) as ChildProcessWithoutNullStreams;
    },
    async close() {},
  };
  const installation = (profile: Parameters<NonNullable<AcpxRuntimeHostDependencies["verifyInstallation"]>>[0]): VerifiedAcpxInstallation => ({
    commandDigest: profile.commandDigest,
    agentServerPackageJsonPath: null,
    agentRuntimePackageJsonPath: null,
    openCommand: async () => command,
  });
  const secret = JSON.stringify({
    ...managedCredential,
    ...(paperclipFacts === undefined ? {} : { paperclip: paperclipFacts }),
  });
  const host = await AcpxRuntimeHost.open({
    runtimeDirectory,
    normalizedSessionId: "managed-credits-session",
    workingDirectory,
    agent: "antigravity",
    model: MODEL,
    permissionMode: "approve-reads",
    systemInstructions: "Follow instructions.",
    environment: { PAPERCLIP_ACPX_ANTIGRAVITY_AUTH_JSON_SECRET: secret },
  }, {
    verifyInstallation: async profile => installation(profile),
    prepareSandbox: async input => {
      const sandbox = await prepareAcpxRuntimeSandbox(input);
      home = sandbox.agentHomeDirectory;
      return sandbox;
    },
    openRuntime: options => openAntigravityAcpRuntime(options),
    reportRetainedCleanupFailure: failure => { throw new Error(`retained cleanup failed: ${String(failure.error)}`); },
  });
  const launches = (await readFile(join(home, "launch-record.jsonl"), "utf8"))
    .trim().split("\n").filter(Boolean).map(line => JSON.parse(line) as { useG1Credits: unknown; useAiCredits: unknown });
  return { home, launches, host };
}

describe("managed Antigravity paid credits fail closed", () => {
  it.each([
    { label: "missing credit facts", facts: undefined, expected: false },
    { label: "invalid non-boolean credit facts", facts: { swarmChannel: "provider_default", usePaidCredits: "true" }, expected: false },
    { label: "explicit false credit facts", facts: { swarmChannel: "provider_default", usePaidCredits: false }, expected: false },
    { label: "explicit true credit facts", facts: { swarmChannel: "provider_default", usePaidCredits: true }, expected: true },
  ])("writes credits $expected for $label and launches with that value", async ({ facts, expected }) => {
    const { home, launches, host } = await openManagedHost(facts);
    try {
      const cliSettings = JSON.parse(await readFile(join(home, "antigravity-cli", "settings.json"), "utf8")) as { useG1Credits: unknown };
      const sharedSettings = JSON.parse(await readFile(join(home, "config", "config.json"), "utf8")) as { userSettings?: { useAiCredits?: unknown } };
      expect(cliSettings.useG1Credits).toBe(expected);
      expect(sharedSettings.userSettings?.useAiCredits).toBe(expected);
      expect(launches).toEqual([{ useG1Credits: expected, useAiCredits: expected }]);
      expect(launches.some(launch => launch.useG1Credits !== false || launch.useAiCredits !== false)).toBe(expected === true);
    } finally {
      await host.close({ reason: "test complete" });
    }
  }, 30_000);
});
