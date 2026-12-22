import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir, userInfo } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it } from "vitest";
import { ACPX_SIDECAR_PROTOCOL_VERSION } from "./sidecar-protocol.js";
import { initializeRequest, SidecarProcess } from "../../test-support/acpx-sidecar-process.js";

// The real sidecar opens an operator-installed agy whose own account checks
// refuse the launch. Only a definite answer from the account (credits on, or
// `agy login --status` exiting 1, "not signed in") is a typed account refusal.
// A status check that times out or ends any other way proves nothing about the
// account, so it keeps its own retryable code.
const peer = `#!${process.execPath}
const fs = require('node:fs');
const mode = fs.readFileSync(process.env.HOME + '/status-mode', 'utf8').trim();
if (process.argv[2] === '--version') { console.log('1.6.0'); process.exit(0); }
if (process.argv[2] === 'login' && process.argv[3] === '--status') {
  if (mode === 'signed-in') process.exit(0);
  if (mode === 'signed-out') process.exit(1);
  if (mode === 'hang') setInterval(() => {}, 1000);
  else process.exit(7);
} else {
  process.exit(9);
}
`;

const roots: string[] = [];
afterEach(() => {
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

async function waitFor(sidecar: SidecarProcess, predicate: (frame: Record<string, unknown>) => boolean, timeoutMs: number) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      return await sidecar.next(predicate);
    } catch (error) {
      if (Date.now() >= deadline) throw new Error(`${error instanceof Error ? error.message : String(error)}; stderr=${sidecar.stderr()}`);
    }
  }
}

async function openWith(input: { status: "signed-in" | "signed-out" | "hang" | "unknown"; creditsOff: boolean }) {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "agy-account-refusal-")));
  roots.push(root);
  const home = join(root, "account"), store = join(home, ".gemini"), path = join(home, "agy.cjs");
  const runtimeDirectory = join(root, "runner"), workingDirectory = join(root, "workspace");
  const sessionId = "agy-account-refusal-session";
  mkdirSync(join(store, "antigravity-cli"), { recursive: true });
  mkdirSync(join(store, "config"), { recursive: true });
  mkdirSync(runtimeDirectory);
  mkdirSync(workingDirectory);
  writeFileSync(join(home, "status-mode"), input.status);
  writeFileSync(join(store, "antigravity-cli", "settings.json"), JSON.stringify({ useG1Credits: !input.creditsOff }));
  writeFileSync(join(store, "config", "config.json"), JSON.stringify({ userSettings: { useAiCredits: !input.creditsOff } }));
  writeFileSync(path, peer, { mode: 0o500 });
  const loader = join(root, "loader.mjs");
  writeFileSync(loader, `import os from "node:os";
import { syncBuiltinESMExports } from "node:module";
const account = os.userInfo();
os.userInfo = () => ({ ...account,
  username: process.env.PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER,
  homedir: process.env.PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME });
syncBuiltinESMExports();
`);
  const sidecar = new SidecarProcess({ loader, environment: {
    PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER: userInfo().username,
    PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME: home,
    PAPERCLIP_ACPX_ANTIGRAVITY_CLI_PATH: path,
    PAPERCLIP_ACPX_CREDENTIAL_BINDING: JSON.stringify({
      schema: "paperclip.acpx_credential_binding.v1", agent: "antigravity", sessionId,
      names: ["PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER", "PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME", "PAPERCLIP_ACPX_ANTIGRAVITY_CLI_PATH"],
    }),
  } });
  try {
    sidecar.write(initializeRequest(1, "antigravity", "gemini-4-argon-medium"));
    expect(await waitFor(sidecar, frame => frame.id === 1, 10_000)).toMatchObject({ ok: true });
    sidecar.write({ protocolVersion: ACPX_SIDECAR_PROTOCOL_VERSION, id: 2, command: "session.open", params: {
      runtimeDirectory, workingDirectory, normalizedSessionId: sessionId, agent: "antigravity", model: "gemini-4-argon-medium",
      permissionMode: "approve-all", permissionModePinned: false, providerPolicy: { readOnly: false },
      systemInstructions: "Follow instructions.", tools: [],
    } });
    return await waitFor(sidecar, frame => frame.id === 2, 30_000);
  } finally {
    await sidecar.close();
  }
}

it("types a definite signed-out status as the sign-in refusal on the sidecar's session.open answer", async () => {
  const opened = await openWith({ status: "signed-out", creditsOff: true });
  expect(opened).toMatchObject({ ok: false, error: { code: "AGY_SIGN_IN_REQUIRED", retryable: false,
    providerFailure: { schema: "paperclip.provider-failure.v1", provider: "antigravity", phase: "startup",
      category: "authentication", retryability: "requires_action", providerCode: "AGY_SIGN_IN_REQUIRED" } } });
}, 40_000);

it("types credits that are not off as the credits refusal on the sidecar's session.open answer", async () => {
  const opened = await openWith({ status: "signed-in", creditsOff: false });
  expect(opened).toMatchObject({ ok: false, error: { code: "AGY_CREDITS_NOT_OFF", retryable: false,
    providerFailure: { schema: "paperclip.provider-failure.v1", provider: "antigravity", phase: "startup",
      category: "permission", retryability: "requires_action", providerCode: "AGY_CREDITS_NOT_OFF" } } });
}, 40_000);

it.each([
  { status: "hang" as const, why: "times out" },
  { status: "unknown" as const, why: "ends with an unknown exit code" },
])("keeps a sign-in status check that $why retryable, without the sign-in refusal", async ({ status }) => {
  const opened = await openWith({ status, creditsOff: true });
  const error = opened.error as { code?: string; retryable?: boolean; providerFailure?: { providerCode?: string; retryability?: string } };
  expect(opened.ok).toBe(false);
  expect(error.code).toBe("AGY_SIGN_IN_STATUS_UNKNOWN");
  expect(error.retryable).toBe(true);
  expect(error.providerFailure?.providerCode).not.toBe("AGY_SIGN_IN_REQUIRED");
  expect(error.providerFailure?.retryability).not.toBe("requires_action");
}, 60_000);
