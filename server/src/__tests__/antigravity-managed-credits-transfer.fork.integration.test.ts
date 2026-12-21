// Fork-only. Paid Google AI credits through the managed server-to-Runner path. A managed Google sign-in home is laid
// out as the managed runtime stores the connection (antigravity-acp/acp_token.json and settings.json, mode 0600), with
// the connection's paid-credits setting missing, malformed, false or true. The REAL server credential preparation
// (prepareAntigravityRunnerCredentials) builds the Runner's credential environment from it, for a local and a remote
// Runner, and the REAL Runner sandbox preparation (prepareAcpxRuntimeSandbox and its owned configuration) writes agy's
// two credits settings from that environment. The test reads the files written. Nothing of ours is replaced.
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it } from "vitest";
import { prepareAntigravityRunnerCredentials } from "../services/native-runtime/antigravity-runner-credentials.js";
import { resolveQualifiedAcpxProfile } from "../../../packages/paperclip-runner/src/drivers/acpx/qualified-profiles.js";
import { createAcpxRecoveryBinding } from "../../../packages/paperclip-runner/src/drivers/acpx/recovery-identity.js";
import { prepareAcpxRuntimeSandbox } from "../../../packages/paperclip-runner/src/drivers/acpx/runtime-sandbox.js";

const MODEL = "gemini-3.8-flash-low";
const signIn = JSON.stringify({
  client_id: "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com", client_secret: "fixture-client-secret",
  refresh_token: "fixture-refresh-token", token_uri: "https://oauth2.googleapis.com/token",
  scopes: ["https://www.googleapis.com/auth/cloud-platform", "https://www.googleapis.com/auth/userinfo.email", "https://www.googleapis.com/auth/aicode"],
});

const roots: string[] = [];
afterEach(async () => {
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

/** The credits settings agy gets in a managed sign-in run whose connection home holds these settings. */
async function creditsAtLaunch(settings: Record<string, unknown>, remote: boolean) {
  const root = await realpath(await mkdtemp(join(tmpdir(), "antigravity-credits-transfer-")));
  roots.push(root);
  // The server side: the managed home of the stored connection.
  const home = join(root, "managed-home"), acp = join(home, "antigravity-acp");
  await mkdir(acp, { recursive: true, mode: 0o700 });
  await writeFile(join(acp, "acp_token.json"), signIn, { mode: 0o600 });
  await writeFile(join(acp, "settings.json"), JSON.stringify(settings), { mode: 0o600 });
  const prepared = await prepareAntigravityRunnerCredentials({ environment: {}, remote, managedHome: home });

  // The Runner side: the sandbox preparation for that run, from the environment the server prepared.
  const runtimeDirectory = join(root, "runtime"), workingDirectory = join(root, "workspace");
  await Promise.all([mkdir(runtimeDirectory), mkdir(workingDirectory)]);
  const binding = await createAcpxRecoveryBinding({
    runtimeDirectory, normalizedSessionId: "credits-transfer", workingDirectory,
    profile: resolveQualifiedAcpxProfile("antigravity", MODEL), requestedModel: MODEL, permissionMode: "approve-reads",
  });
  const sandbox = await prepareAcpxRuntimeSandbox({ binding, agent: "antigravity", environment: prepared.environment });
  await sandbox.initializeOwnedConfiguration?.();
  const cli = JSON.parse(await readFile(join(sandbox.agentHomeDirectory, "antigravity-cli", "settings.json"), "utf8")) as Record<string, unknown>;
  const shared = JSON.parse(await readFile(join(sandbox.agentHomeDirectory, "config", "config.json"), "utf8")) as { userSettings?: Record<string, unknown> };
  return { useG1Credits: cli.useG1Credits, useAiCredits: shared.userSettings?.useAiCredits };
}

const oauth = { auth: { type: "oauth-personal" } };
it.each([
  { label: "missing", settings: oauth, expected: false },
  { label: "malformed (a string)", settings: { ...oauth, usePaidCredits: "true" }, expected: false },
  { label: "false", settings: { ...oauth, usePaidCredits: false }, expected: false },
  { label: "true", settings: { ...oauth, usePaidCredits: true }, expected: true },
].flatMap(row => [false, true].map(remote => ({ ...row, remote, runner: remote ? "remote" : "local" }))))(
  "a $runner Runner writes paid credits $expected when the connection's setting is $label",
  async ({ settings, remote, expected }) => {
    expect(await creditsAtLaunch(settings, remote)).toEqual({ useG1Credits: expected, useAiCredits: expected });
  },
);
