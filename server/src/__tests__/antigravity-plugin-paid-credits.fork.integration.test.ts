// Fork-only. Paid Google AI credits stay off for a plugin Runner unless the connection turned them on. The credential
// a plugin Runner receives carries the connection's explicit setting, false included, so a Runner that treats a
// missing setting as on also keeps credits off. The real credential preparation reads a real managed home, laid out as
// prepareManagedAiRuntime writes it (antigravity-acp/acp_token.json and settings.json, mode 0600). Nothing is mocked.
import { mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it } from "vitest";
import { preparePluginRunnerCredentials } from "../services/native-runtime/plugin-runner-credentials.js";

const signIn = JSON.stringify({
  client_id: "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com", client_secret: "fixture-client-secret",
  refresh_token: "fixture-refresh-token", token_uri: "https://oauth2.googleapis.com/token",
  scopes: ["https://www.googleapis.com/auth/cloud-platform", "https://www.googleapis.com/auth/userinfo.email", "https://www.googleapis.com/auth/aicode"],
});

const roots: string[] = [];
afterEach(async () => {
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

/** A managed Google sign-in home with the given Antigravity settings, as the managed runtime prepares it. */
async function managedHome(settings: Record<string, unknown>) {
  const root = await realpath(await mkdtemp(join(tmpdir(), "antigravity-plugin-paid-credits-")));
  roots.push(root);
  const provider = join(root, "provider"), acp = join(provider, "antigravity-acp");
  await mkdir(acp, { recursive: true, mode: 0o700 });
  await writeFile(join(acp, "acp_token.json"), signIn, { mode: 0o600 });
  await writeFile(join(acp, "settings.json"), JSON.stringify(settings), { mode: 0o600 });
  return provider;
}

/** The credential the plugin Runner receives for that home. */
async function transferred(settings: Record<string, unknown>) {
  const prepared = await preparePluginRunnerCredentials({ provider: "antigravity", identity: "fixture-identity",
    accountIdentity: "fixture-account", home: await managedHome(settings), environment: {} });
  expect(prepared.credential).toMatchObject({ type: "auth-file", provider: "antigravity" });
  const content = JSON.parse((prepared.credential as { content: string }).content) as Record<string, unknown>;
  expect(content.refresh_token).toBe("fixture-refresh-token");
  return content;
}

const oauth = { auth: { type: "oauth-personal" } };

it.each([
  // The managed runtime writes usePaidCredits false for a connection that leaves it unset (the managed subscription
  // test checks that file); this is that home.
  { label: "a connection that leaves paid credits unset", settings: { ...oauth, usePaidCredits: false }, expected: false },
  { label: "a connection with paid credits off", settings: { ...oauth, usePaidCredits: false }, expected: false },
  { label: "a connection with paid credits on", settings: { ...oauth, usePaidCredits: true }, expected: true },
])("hands the plugin Runner usePaidCredits $expected for $label", async ({ settings, expected }) => {
  expect((await transferred(settings)).paperclip).toEqual({ usePaidCredits: expected });
});

it("hands over no paid-credit setting for an older home that has none, which the Runner treats as off", async () => {
  expect((await transferred(oauth)).paperclip).toBeUndefined();
});
