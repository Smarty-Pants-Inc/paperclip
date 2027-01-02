import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { companies, createDb, environments } from "@paperclipai/db";
import type { LoginPtySession } from "@paperclipai/adapter-utils/login-pty-transport";
import { startLocalBrowserLogin, type LocalBrowserLoginState } from "../services/local-ai-browser-login.js";
import { createDbSetupTokenCleanupStore, SetupTokenSessionService } from "../services/setup-token-session.js";
import { buildSetupTokenLoginTransport } from "../services/setup-token-transport-binding.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Signing in to a provider runs the provider's own program on a terminal. Here that program is a small stand-in; the
// terminal, its process and everything of ours in between are real.
// Changing one of these runs this file on a pull request (scripts/ci/near-suites.mjs reads the paths):
// "../../../packages/adapters/grok-local/src/server/browser-login.ts"
// "../../../packages/adapters/grok-local/src/server/device-login-parse.ts"
const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };
const pidIn = (file: string) => vi.waitFor(() => { expect(existsSync(file)).toBe(true); const pid = Number(readFileSync(file, "utf8")); expect(pid).toBeGreaterThan(0); return pid; },
  { timeout: 15_000, interval: 25 });
const gone = (pid: number) => vi.waitFor(() => expect(alive(pid)).toBe(false), { timeout: 10_000, interval: 25 });

describe.skipIf(process.platform === "win32")("signing in to Grok on this computer", () => {
  const challenge = "AbCdEfGhIjKlMnOpQrStUv", uuid = "3f2b8c1e-4d5a-4b6c-8d7e-9f0a1b2c3d4e";
  const link = `https://cursor.com/api/auth/login?redirect_uri=%2FloginDeepControl%3Fchallenge%3D${challenge}%26uuid%3D${uuid}%26mode%3Dlogin&force_login=true`;
  const device = "https://accounts.x.ai/oauth2/device";
  const deviceText = (url: string, code: string) => `\n\x1b[36mTo sign in, open this URL in your browser:\x1b[0m\n\n  ${url}\n\nConfirm this code in your browser:\n\n  \x1b[1m${code}\x1b[0m\n`;
  let root: string;
  let login: LocalBrowserLoginState | undefined;

  /** The program shows its menu if told to, prints the text, and then waits for its word to end. */
  async function grok(text: string, menu = false) {
    root = await mkdtemp(join(tmpdir(), "grok-sign-in-"));
    const home = join(root, "home");
    await mkdir(home);
    await writeFile(join(root, "text"), text);
    await writeFile(join(root, "grok"), `#!/usr/bin/env python3
import os, sys, time, tty
root = ${JSON.stringify(root)}
tty.setraw(0)
def out(text): sys.stdout.write(text.replace("\\n", "\\r\\n")); sys.stdout.flush()
if ${menu ? "True" : "False"}:
    out("Choose a sign-in method\\n> Sign in with Cursor\\n  Sign in with Grok\\n")
    seen = b""
    while not seen.endswith(b"\\r"): seen += os.read(0, 1)
    if seen != b"\\x1b[B\\r": sys.exit(7)
out(open(root + "/text").read())
with open(root + "/pid.new", "w") as f: f.write(str(os.getpid()))
os.rename(root + "/pid.new", root + "/pid")
while not os.path.exists(root + "/end"): time.sleep(0.02)
`, { mode: 0o755 });
    vi.stubEnv("PATH", `${root}${delimiter}${process.env.PATH}`);
    login = startLocalBrowserLogin("xai", home);
    return { login, pid: await pidIn(join(root, "pid")), end: () => writeFile(join(root, "end"), "") };
  }
  const ended = (state: LocalBrowserLoginState) => vi.waitFor(() => { expect(state.outcome).toBeDefined(); return state.outcome; }, { timeout: 10_000, interval: 25 });
  afterEach(async () => {
    await login?.abort();
    login = undefined;
    vi.unstubAllEnvs();
    await rm(root, { recursive: true, force: true });
  });

  it("picks Grok in the menu and shows the person the link", async () => {
    const run = await grok(`Open this URL in a browser to sign in:\n\n  ${link}\n\nWaiting...\n`, true);
    await vi.waitFor(() => expect(run.login.authorizationUrl).toBe(link), { timeout: 5_000 });
    expect(run.login.code).toBeUndefined();
    expect(run.login.outcome).toBeUndefined();
    await run.end();
    expect(await ended(run.login)).toBe("success");
  });

  it("shows the address and the code of an older program", async () => {
    const run = await grok(deviceText(`${device}?user_code=ABCD-1234`, "ABCD-1234"));
    await vi.waitFor(() => expect(run.login).toMatchObject({ authorizationUrl: `${device}?user_code=ABCD-1234`, code: "ABCD-1234" }), { timeout: 5_000 });
  });

  it.each([
    ["another host", link.replace("https://cursor.com", "https://cursor.com.evil.test")],
    ["no encryption", link.replace("https://", "http://")],
    ["a name and password", link.replace("https://", "https://user:pass@")],
    ["a way out to another site", link.replace("redirect_uri=%2F", "redirect_uri=https%3A%2F%2Fevil.test%2F")],
    ["a broken id", link.replace(uuid, "not-a-uuid")],
    ["another code than the one below it", deviceText(`${device}?user_code=WXYZ-1234`, "ABCD-1234")],
    ["two codes", deviceText(`${device}?user_code=ABCD-1234&user_code=ABCD-1234`, "ABCD-1234")],
    ["something added to it", deviceText(`${device}?user_code=ABCD-1234&session=1`, "ABCD-1234")],
    ["another device host", deviceText("https://accounts.example.test/oauth2/device?user_code=ABCD-1234", "ABCD-1234")],
    ["another device page", deviceText(`${device}/extra?user_code=ABCD-1234`, "ABCD-1234")],
  ])("never shows an address with %s", async (_what, text) => {
    const run = await grok(`${text}\n`);
    await run.end();
    await ended(run.login);
    expect(run.login.authorizationUrl).toBeUndefined();
    expect(run.login.code).toBeUndefined();
  });

  it("ends the program when the person gives up", async () => {
    const run = await grok(`  ${link}\n`);
    await vi.waitFor(() => expect(run.login.authorizationUrl).toBe(link), { timeout: 5_000 });
    await run.login.abort();
    await gone(run.pid);
    expect(await ended(run.login)).toBe("failure");
  });
});

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported || process.platform === "win32")("signing in to Claude in a sandbox", () => {
  const url = "https://claude.ai/oauth/authorize?AbCdEfGhIjKlMnOpQrStUvWxYz012345";
  const token = "sk-ant-oat01-AAAABBBBCCCCDDDDEEEE11112222FFFFGGGG_HHHH-IIII";
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string;
  const terminals: ChildProcess[] = [];
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("sign-in-terminals-");
    db = createDb(database.connectionString);
    root = await mkdtemp(join(tmpdir(), "claude-sign-in-"));
    // It takes the code only as a person types it: the code first, then Enter.
    await writeFile(join(root, "claude"), `
import os, sys, tty
tty.setraw(0)
def out(text): sys.stdout.write(text.replace("\\n", "\\r\\n")); sys.stdout.flush()
with open(sys.argv[1] + ".new", "w") as f: f.write(str(os.getpid()))
os.rename(sys.argv[1] + ".new", sys.argv[1])
out("Welcome to Claude Code\\nBrowser didn't open? Use the url below to sign in (c to copy)\\n${url}\\nPaste code here if prompted >\\n")
typed = b""
while not typed.endswith(b"\\r"): typed += os.read(0, 1)
if typed != b"the-code\\r": sys.exit(9)
out("\\nYour OAuth token (valid for 1 year):\\n\\n${token}\\n\\nStore this token securely. You won't be able to see it again.\\n")
`);
  }, 60_000);
  afterAll(async () => {
    for (const child of terminals) child.stdin!.end();
    await db?.$client.end();
    await database?.cleanup();
    if (root) await rm(root, { recursive: true, force: true });
  });

  /** The sandbox provider's part: a terminal with the program on it. */
  function terminal(pidFile: string): LoginPtySession {
    const child = spawn("python3", ["-u", "-c", `
import os, pty, select, sys
pid, master = pty.fork()
if pid == 0: os.execvp("python3", ["python3", *sys.argv[1:]])
while True:
    ready, _, _ = select.select([master, 0], [], [])
    if 0 in ready:
        data = os.read(0, 4096)
        if not data: os.kill(pid, 9); break
        os.write(master, data)
    if master in ready:
        try: data = os.read(master, 4096)
        except OSError: break
        if not data: break
        os.write(1, data)
sys.exit(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) & 255)`, join(root, "claude"), pidFile], { stdio: ["pipe", "pipe", "inherit"] });
    terminals.push(child);
    const exit = new Promise<{ exitCode: number | null }>(resolve => child.once("close", exitCode => resolve({ exitCode })));
    return {
      onData: listener => { child.stdout.on("data", (bytes: Buffer) => listener(bytes.toString("utf8"))); },
      write: data => { child.stdin.write(data); },
      wait: () => exit,
      kill: () => { child.stdin.end(); },
      close: async () => {},
    };
  }

  async function signIn(opening: Promise<void> = Promise.resolve()) {
    const companyId = randomUUID(), pidFile = join(root, randomUUID());
    await db.insert(companies).values({ id: companyId, name: "Made up", issuePrefix: `S${companyId.slice(0, 5).toUpperCase()}` });
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${companyId}`, driver: "sandbox", config: {} }).returning();
    const scope = { companyId, ownerUserId: "person", adapterType: "claude_local", environmentId: environment!.id };
    const released: string[] = [], saved: string[] = [];
    const transport = buildSetupTokenLoginTransport({
      store: createDbSetupTokenCleanupStore(db),
      sandbox: {
        acquire: async () => ({ leaseId: pidFile, openPtySession: async () => { await opening; return terminal(pidFile); } }),
        release: async leaseId => { released.push(leaseId); },
      },
    });
    const service = new SetupTokenSessionService({ ...transport, rateLimiter: { consume: () => ({ allowed: true, retryAfterSeconds: 0 }) },
      completeCredential: async ({ token: minted }) => { saved.push(minted); } });
    const { sessionId } = await service.start(scope);
    return { service, sessionId, scope, pidFile, released, saved };
  }

  it("types the person's code into the program and saves what it answers", async () => {
    const { service, sessionId, scope, pidFile, saved, released } = await signIn();
    const pid = await pidIn(pidFile);
    await vi.waitFor(() => expect(service.readPrompt(sessionId, scope)).toMatchObject({ loginUrl: url }), { timeout: 10_000 });
    service.submitCode(sessionId, scope, "the-code");
    await vi.waitFor(() => expect(saved).toEqual([token]), { timeout: 10_000 });
    await vi.waitFor(() => expect(released).toEqual([pidFile]), { timeout: 10_000 });
    await gone(pid);
    await service.shutdown();
  });

  it("ends the program when the person gives up, also when its terminal was still opening", async () => {
    const running = await signIn();
    const pid = await pidIn(running.pidFile);
    await running.service.cancel(running.sessionId, running.scope);
    await gone(pid);

    let open!: () => void;
    const late = await signIn(new Promise<void>(resolve => { open = resolve; }));
    await late.service.cancel(late.sessionId, late.scope);
    const before = terminals.length;
    open();
    // This terminal ends only after the program on it.
    await vi.waitFor(() => { expect(terminals).toHaveLength(before + 1); expect(terminals.at(-1)!.exitCode).not.toBeNull(); }, { timeout: 10_000, interval: 25 });
    expect([...running.saved, ...late.saved]).toEqual([]);
  });
});
