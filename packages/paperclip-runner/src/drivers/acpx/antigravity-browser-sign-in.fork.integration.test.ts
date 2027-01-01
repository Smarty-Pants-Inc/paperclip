// A person signs in to Google Antigravity: the Runner starts `agy --login`, shows its link, hands over what the person
// pastes, and keeps one saved sign-in. The stand-in `agy` runs as a real process through the Runner's verified launcher,
// in a real private folder; only Google (its CLI's pinned download and its web answer) is made up. antigravity-auth.test.ts
// has the same flow but ends at the update switch, which it expects to be `1`; Google's CLI reads only `true`.
import { access, mkdtemp, readFile, realpath, readdir, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { NativeAcpxDistributionInput } from "./native-distribution-integrity.js";

const pinned = vi.hoisted(() => ({ current: undefined as unknown }));
vi.mock("./antigravity-installation.js", async original => ({
  ...await original<typeof import("./antigravity-installation.js")>(),
  // The real pin admits only Google's own file. Everything after it, the check of the file included, is the Runner's.
  antigravityNativeDistributionSpec: (_platform: string, _architecture: string, args: string[]) =>
    ({ ...pinned.current as NativeAcpxDistributionInput, fixedArguments: args }),
}));
import { startAntigravityBrowserLogin, verifyAntigravityCredential } from "./antigravity-auth.js";
import { fixture, roots, useNativeStoreFixtures } from "./native-distribution-integrity.test-support.js";

useNativeStoreFixtures();
afterEach(() => { vi.unstubAllEnvs(); vi.unstubAllGlobals(); });

const CLIENT_ID = "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com";
const SCOPES = ["cloud-platform", "userinfo.email", "aicode"].map(scope => `https://www.googleapis.com/auth/${scope}`).concat("openid");

const link = (state: string) => "https://accounts.google.com/o/oauth2/auth?" + new URLSearchParams({
  access_type: "offline", client_id: CLIENT_ID, code_challenge: "a".repeat(43), code_challenge_method: "S256", prompt: "consent",
  redirect_uri: "https://antigravity.google/oauth-callback", response_type: "code",
  scope: [...SCOPES, ...["userinfo.profile", "cclog", "experimentsandconfigs"].map(scope => `https://www.googleapis.com/auth/${scope}`)].join(" "),
  state,
});

/** Google's CLI: prints the link, takes one line, saves its token under GEMINI_HOME and ends. */
const agy = (url: string) => `#!${process.execPath}
const fs = require('node:fs'), path = require('node:path'), home = process.env.GEMINI_HOME;
process.stdout.write('Open this link in a browser to log in with Google:\\n\\n  ${url}\\n\\nThen paste the authorization code and press Enter:\\n');
require('node:readline').createInterface({ input: process.stdin }).once('line', line => {
  fs.writeFileSync(path.join(home, 'seen.json'), JSON.stringify({ line, args: process.argv.slice(2), env: process.env }));
  fs.mkdirSync(path.join(home, 'antigravity-cli'), { recursive: true });
  fs.writeFileSync(path.join(home, 'antigravity-cli', 'antigravity-oauth-token'), JSON.stringify({ auth_method: 'consumer', token: {
    access_token: 'made-up-access', refresh_token: 'made-up-refresh', token_type: 'Bearer', expiry: '2099-01-01T00:00:00Z' } }), { mode: 0o600 });
  process.exit(0);
});
`;

describe("Google Antigravity sign-in with a real process", () => {
  it("hands the pasted address to agy, keeps one private sign-in, and gives agy nothing of the host", async () => {
    const state = `sign_in_${Date.now()}`, code = `4/0made-up-code-${Date.now()}`;
    pinned.current = await fixture({ script: agy(link(state)) });
    const home = await realpath(await mkdtemp(join(tmpdir(), "antigravity-sign-in-")));
    roots.push(home);
    const hostNames = ["GEMINI_API_KEY", "GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_API_KEY", "HTTP_PROXY", "HTTPS_PROXY", "PYTHONSTARTUP"];
    for (const name of hostNames) vi.stubEnv(name, "host-value");
    const asked: Array<{ url: string; authorization: string | null }> = [];
    vi.stubGlobal("fetch", async (url: string, options: RequestInit) => {
      asked.push({ url, authorization: new Headers(options.headers).get("Authorization") });
      return Response.json({ email: "person@example.test", email_verified: true });
    });

    const login = startAntigravityBrowserLogin(home);
    try {
      await vi.waitFor(() => expect(login.submitRedirect).toBeTypeOf("function"), { timeout: 10_000 });
      expect(login.authorizationUrl).toBe(link(state));

      // An address from another attempt is refused and never reaches agy.
      const address = (of: string) => `https://antigravity.google/oauth-callback?state=${of}&code=${encodeURIComponent(code)}`;
      await expect(login.submitRedirect!(address("another_attempt"))).rejects.toThrow("does not match this Google sign-in attempt");
      await expect(access(join(home, "seen.json"))).rejects.toMatchObject({ code: "ENOENT" });

      await login.submitRedirect!(`${address(state)}&scope=email&extra=ignored`);
      expect(login.submitRedirect).toBeUndefined();
      await vi.waitFor(() => expect(login.outcome).toBe("success"), { timeout: 10_000 });

      const seen = JSON.parse(await readFile(join(home, "seen.json"), "utf8")) as { line: string; args: string[]; env: Record<string, string> };
      expect(seen.line).toBe(address(state));
      expect(seen.args).toEqual(["--login", "--gemini-dir", home, "--disable-telemetry"]);
      expect(seen.env).toMatchObject({ GEMINI_HOME: home, HOME: join(home, "host-home"), AGY_CLI_DISABLE_AUTO_UPDATE: "true",
        AGY_ACP_FORCE_FILE_STORAGE: "1", AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "1", BROWSER: "/usr/bin/true" });
      expect(hostNames.filter(name => name in seen.env)).toEqual([]);
      expect(JSON.stringify(seen.env)).not.toContain("host-value");

      // One saved sign-in in our form, private to its owner; the CLI's own copy is gone.
      const saved = join(home, "antigravity-acp", "acp_token.json");
      const credential = { client_id: CLIENT_ID, refresh_token: "made-up-refresh", token_uri: "https://oauth2.googleapis.com/token",
        scopes: SCOPES, auth_method: "consumer" };
      expect(JSON.parse(await readFile(saved, "utf8"))).toEqual(credential);
      expect((await stat(saved)).mode & 0o777).toBe(0o600);
      expect(await readdir(join(home, "antigravity-cli"))).toEqual([]);

      // Google is asked once whose sign-in it is; while the window is open the answer is kept.
      const verified = await verifyAntigravityCredential(home);
      expect(verified.accountEmail).toBe("person@example.test");
      expect(JSON.parse(verified.credential)).toEqual(credential);
      expect(asked).toEqual([{ url: "https://www.googleapis.com/oauth2/v3/userinfo", authorization: "Bearer made-up-access" }]);
    } finally { await login.abort(); }
  }, 60_000);
});
