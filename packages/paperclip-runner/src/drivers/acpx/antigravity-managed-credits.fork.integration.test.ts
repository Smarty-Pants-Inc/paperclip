// Fork-only. A managed Google sign-in run spends paid Google AI credits only when the connection's credential facts
// say true. The real sandbox preparation writes both of agy's credits settings into a real managed home for each kind
// of facts: missing, malformed, explicit false and explicit true. Nothing of ours is replaced; the test reads the files
// the preparation wrote. The home starts with credits on in config.json, so a stale value cannot survive.
import { mkdir, mkdtemp, readFile, realpath, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it } from "vitest";
import { resolveQualifiedAcpxProfile } from "./qualified-profiles.js";
import { createAcpxRecoveryBinding } from "./recovery-identity.js";
import { prepareAcpxRuntimeSandbox } from "./runtime-sandbox.js";

const MODEL = "gemini-3.8-flash-low";
const roots: string[] = [];
afterEach(async () => {
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

const signIn = {
  client_id: "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com",
  client_secret: "fixture-client-secret",
  refresh_token: "fixture-refresh-token",
  token_uri: "https://oauth2.googleapis.com/token",
  // The scopes a Google sign-in for Antigravity must carry (antigravity-auth.ts).
  scopes: [
    "https://www.googleapis.com/auth/cloud-platform",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/aicode",
  ],
};

/** The credits settings a managed sign-in run's home holds after the real preparation, for this secret. */
async function preparedCredits(secret: string) {
  const root = await realpath(await mkdtemp(join(tmpdir(), "antigravity-managed-credits-")));
  roots.push(root);
  const runtimeDirectory = join(root, "runtime"), workingDirectory = join(root, "workspace");
  await Promise.all([mkdir(runtimeDirectory), mkdir(workingDirectory)]);
  const binding = await createAcpxRecoveryBinding({
    runtimeDirectory, normalizedSessionId: "managed-credits", workingDirectory,
    profile: resolveQualifiedAcpxProfile("antigravity", MODEL), requestedModel: MODEL, permissionMode: "approve-reads",
  });
  const environment = { PAPERCLIP_ACPX_ANTIGRAVITY_AUTH_JSON_SECRET: secret };
  // A home from an earlier run that had credits on.
  const first = await prepareAcpxRuntimeSandbox({ binding, agent: "antigravity", environment });
  await mkdir(join(first.agentHomeDirectory, "config"), { recursive: true, mode: 0o700 });
  await writeFile(join(first.agentHomeDirectory, "config", "config.json"),
    JSON.stringify({ theme: "dark", userSettings: { telemetry: false, useAiCredits: true } }), { mode: 0o600 });
  const sandbox = await prepareAcpxRuntimeSandbox({ binding, agent: "antigravity", environment });
  await sandbox.initializeOwnedConfiguration?.();
  const cli = join(sandbox.agentHomeDirectory, "antigravity-cli", "settings.json");
  const shared = join(sandbox.agentHomeDirectory, "config", "config.json");
  expect([(await stat(cli)).mode & 0o777, (await stat(shared)).mode & 0o777]).toEqual([0o600, 0o600]);
  return {
    cli: JSON.parse(await readFile(cli, "utf8")) as Record<string, unknown>,
    shared: JSON.parse(await readFile(shared, "utf8")) as Record<string, unknown>,
  };
}

it.each([
  { label: "missing credential facts", secret: JSON.stringify(signIn), expected: false },
  { label: "malformed facts (a string)", secret: JSON.stringify({ ...signIn, paperclip: "usePaidCredits" }), expected: false },
  { label: "malformed facts (a non-boolean value)", secret: JSON.stringify({ ...signIn, paperclip: { usePaidCredits: "true" } }), expected: false },
  { label: "explicit false facts", secret: JSON.stringify({ ...signIn, paperclip: { usePaidCredits: false } }), expected: false },
  { label: "explicit true facts", secret: JSON.stringify({ ...signIn, paperclip: { usePaidCredits: true } }), expected: true },
])("writes paid credits $expected into a managed sign-in home for $label", async ({ secret, expected }) => {
  expect(await preparedCredits(secret)).toEqual({
    cli: { useG1Credits: expected },
    shared: { theme: "dark", userSettings: { telemetry: false, useAiCredits: expected } },
  });
});
