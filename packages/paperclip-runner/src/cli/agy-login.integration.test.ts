import { execFile } from "node:child_process";
import { lstat, mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir, userInfo } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { afterEach, expect, it } from "vitest";

const execute = promisify(execFile);
const tsxLoader = createRequire(import.meta.url).resolve("tsx");
const packageRoot = fileURLToPath(new URL("../..", import.meta.url));
const loginCli = fileURLToPath(new URL("./agy-login.ts", import.meta.url));
const usageCli = fileURLToPath(new URL("./agy-usage.ts", import.meta.url));

// The stand-in records every launch and the credits settings visible at that
// exact launch. Its output is only what the real CLI would consume.
const standIn = `#!${process.execPath}
const fs = require('node:fs');
const store = process.env.HOME + '/.gemini';
const read = name => { try { return JSON.parse(fs.readFileSync(store + '/' + name, 'utf8')); } catch { return null; } };
fs.appendFileSync(store + '/launches.jsonl', JSON.stringify({
  args: process.argv.slice(2),
  cli: read('antigravity-cli/settings.json'),
  shared: read('config/config.json'),
}) + '\\n');
// Google's CLI rewrites settings.json at startup and drops keys set to their default; useG1Credits is off by default
// (https://antigravity.google/docs/settings). A case opts in, as a real account does after agy's first start.
const cli = read('antigravity-cli/settings.json');
if (fs.existsSync(store + '/normalizes-at-startup') && cli && cli.useG1Credits === false) {
  delete cli.useG1Credits;
  fs.writeFileSync(store + '/antigravity-cli/settings.json', JSON.stringify(cli));
}
if (process.argv[2] === '--version') { console.log('1.6.0'); process.exit(0); }
if (process.argv[2] === 'login' && process.argv[3] === '--status') process.exit(fs.existsSync(store + '/signed-out') ? 1 : 0);
if (process.argv[2] === 'usage' && process.argv[3] === '--json') {
  console.log(JSON.stringify({status:'SUCCESS',command:{name:'usage',data:{groups:[{name:'Test',buckets:[{id:'test',window:'5h',remaining_fraction:0.75}]}]}}}));
  process.exit(0);
}
process.exit(9);
`;

// The one substitution: the OS home lookup reports the fixture home for the test's own OS user, because the CLI
// runs agy only for that user's account home and a test must not write into the real one.
const loader = `import os from "node:os";
import { syncBuiltinESMExports } from "node:module";
const account = os.userInfo();
os.userInfo = () => ({ ...account, homedir: process.env.TEST_AGY_HOME });
syncBuiltinESMExports();
`;

// The CLI does not run agy's sign-in check when the host user has a session bus (agy may pick another session store
// there). Read the host the same way, so each case expects what this host must do.
const sessionBus = process.platform === "linux"
  && await lstat(`/run/user/${process.getuid!()}/bus`).then(info => info.isSocket(), () => false);
const statusLaunches = sessionBus ? [["--version"]] : [["--version"], ["login", "--status"]];
const signedInStatus = sessionBus ? { signedIn: null, creditsOff: true, reason: "session_bus" } : { signedIn: true, creditsOff: true };

type Fixture = Awaited<ReturnType<typeof setup>>;
type Launch = { args: string[]; cli: Record<string, unknown> | null; shared: Record<string, unknown> | null };
const roots: string[] = [];
afterEach(async () => {
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

async function setup(creditsOff: boolean) {
  const root = await realpath(await mkdtemp(join(tmpdir(), "agy-login-cli-")));
  roots.push(root);
  const home = join(root, "account"), store = join(home, ".gemini");
  const cli = join(store, "antigravity-cli/settings.json");
  const shared = join(store, "config/config.json");
  await mkdir(join(store, "antigravity-cli"), { recursive: true });
  await mkdir(join(store, "config"), { recursive: true });
  await writeFile(cli, JSON.stringify({ useG1Credits: !creditsOff, other: 3 }));
  await writeFile(shared, JSON.stringify({ userSettings: { useAiCredits: !creditsOff, theme: "dark" }, unrelated: true }));
  const agyPath = join(home, "agy.cjs");
  await writeFile(agyPath, standIn, { mode: 0o500 });
  const loaderPath = join(root, "loader.mjs");
  await writeFile(loaderPath, loader);
  return { root, home, store, cli, shared, agyPath, loaderPath };
}

async function runCli(entry: string, args: string[], fixture: Fixture) {
  try {
    const { stdout, stderr } = await execute(process.execPath,
      ["--import", tsxLoader, "--import", fixture.loaderPath, entry, ...args],
      { cwd: packageRoot, env: { PATH: process.env.PATH ?? "/usr/bin:/bin", LANG: "C.UTF-8",
        HOME: fixture.home, TEST_AGY_HOME: fixture.home }, timeout: 20_000, maxBuffer: 1024 * 1024 });
    return { code: 0, stdout, stderr };
  } catch (error) {
    const failed = error as { code?: number | string | null; stdout?: string; stderr?: string };
    return { code: typeof failed.code === "number" ? failed.code : -1, stdout: failed.stdout ?? "", stderr: failed.stderr ?? "" };
  }
}

async function launches(fixture: Fixture): Promise<Launch[]> {
  const text = await readFile(join(fixture.store, "launches.jsonl"), "utf8").catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return "";
    throw error;
  });
  return text.split("\n").filter(Boolean).map(line => JSON.parse(line) as Launch);
}

function useAiCredits(launch: Launch) {
  return (launch.shared?.userSettings as { useAiCredits?: unknown } | undefined)?.useAiCredits;
}

it("answers account status with credits on without launching agy, so the board can offer the credits-off action", async () => {
  const fixture = await setup(false);
  const result = await runCli(loginCli, ["status", userInfo().username, fixture.home, fixture.agyPath], fixture);
  expect(result).toMatchObject({ code: 0, stderr: "" });
  expect(JSON.parse(result.stdout.trim())).toEqual({ signedIn: null, creditsOff: false, reason: "credits_on" });
  expect(await launches(fixture)).toEqual([]);
});

it("writes both credits-off preferences before the first agy launch", async () => {
  const fixture = await setup(false);
  const result = await runCli(loginCli, ["credits-off", userInfo().username, fixture.home, fixture.agyPath], fixture);
  expect(result).toMatchObject({ code: 0, stderr: "" });
  const recorded = await launches(fixture);
  expect(recorded.length).toBeGreaterThan(0);
  for (const launch of recorded) {
    expect(launch.cli?.useG1Credits).toBe(false);
    expect(useAiCredits(launch)).toBe(false);
  }
  expect(recorded[0]!.args).toEqual(["--version"]);
  expect(JSON.parse(await readFile(fixture.cli, "utf8"))).toEqual({ useG1Credits: false, other: 3 });
  expect(JSON.parse(await readFile(fixture.shared, "utf8"))).toEqual({
    userSettings: { useAiCredits: false, theme: "dark" }, unrelated: true,
  });
  expect(recorded.map(launch => launch.args)).toEqual(statusLaunches);
  expect(result.stdout.trim().split("\n")).toEqual([
    "useG1Credits", "userSettings.useAiCredits", JSON.stringify(signedInStatus),
  ]);
});

it("refuses usage with credits on without launching agy", async () => {
  const fixture = await setup(false);
  const result = await runCli(usageCli, [userInfo().username, fixture.home, fixture.agyPath], fixture);
  expect(result).toMatchObject({ code: 1, stdout: "" });
  expect(await launches(fixture)).toEqual([]);
});

it("keeps status and usage working when credits are off", async () => {
  const statusFixture = await setup(true);
  const status = await runCli(loginCli, ["status", userInfo().username, statusFixture.home, statusFixture.agyPath], statusFixture);
  expect(status).toMatchObject({ code: 0, stderr: "" });
  expect(JSON.parse(status.stdout.trim())).toEqual(signedInStatus);
  expect((await launches(statusFixture)).map(launch => launch.args)).toEqual(statusLaunches);

  const usageFixture = await setup(true);
  const usage = await runCli(usageCli, [userInfo().username, usageFixture.home, usageFixture.agyPath], usageFixture);
  expect(usage).toMatchObject({ code: 0, stderr: "" });
  expect(JSON.parse(usage.stdout)).toMatchObject({ status: "SUCCESS",
    command: { name: "usage", data: { groups: [{ name: "Test", buckets: [{ id: "test", window: "5h", remaining_fraction: 0.75 }] }] } } });
  expect((await launches(usageFixture)).map(launch => launch.args)).toEqual([["--version"], ["usage", "--json"]]);
});

it("keeps checking sign-in after credits-off when agy drops the default useG1Credits at startup", async () => {
  // A real account with credits off has userSettings.useAiCredits false and no useG1Credits: agy dropped Google's
  // default. Status, the credits report and usage must read that as off, not refuse it.
  const fixture = await setup(false);
  await writeFile(join(fixture.store, "normalizes-at-startup"), "");
  const off = await runCli(loginCli, ["credits-off", userInfo().username, fixture.home, fixture.agyPath], fixture);
  expect(off).toMatchObject({ code: 0, stderr: "" });
  expect(off.stdout.trim().split("\n")).toEqual(["useG1Credits", "userSettings.useAiCredits", JSON.stringify(signedInStatus)]);
  expect(JSON.parse(await readFile(fixture.cli, "utf8"))).toEqual({ other: 3 });
  expect(JSON.parse(await readFile(fixture.shared, "utf8"))).toEqual({
    userSettings: { useAiCredits: false, theme: "dark" }, unrelated: true,
  });

  const status = await runCli(loginCli, ["status", userInfo().username, fixture.home, fixture.agyPath], fixture);
  expect(status).toMatchObject({ code: 0, stderr: "" });
  expect(JSON.parse(status.stdout.trim())).toEqual(signedInStatus);
  const usage = await runCli(usageCli, [userInfo().username, fixture.home, fixture.agyPath], fixture);
  expect(usage).toMatchObject({ code: 0, stderr: "" });
  expect(JSON.parse(usage.stdout)).toMatchObject({ status: "SUCCESS", command: { name: "usage" } });
  expect((await launches(fixture)).map(launch => launch.args)).toEqual([
    ...statusLaunches, ...statusLaunches, ["--version"], ["usage", "--json"],
  ]);
  for (const launch of await launches(fixture)) {
    expect(launch.cli?.useG1Credits === false || (launch.cli !== null && !Object.hasOwn(launch.cli, "useG1Credits"))).toBe(true);
    expect(useAiCredits(launch)).toBe(false);
  }
});

it("answers not confirmed off, without launching agy, when a credits setting is missing or unreadable", async () => {
  const fixture = await setup(true);
  for (const [file, content] of [[fixture.cli, "{"], [fixture.shared, JSON.stringify({ userSettings: {} })]] as const) {
    const saved = await readFile(file, "utf8");
    await writeFile(file, content);
    const result = await runCli(loginCli, ["status", userInfo().username, fixture.home, fixture.agyPath], fixture);
    expect(result).toMatchObject({ code: 0, stderr: "" });
    expect(JSON.parse(result.stdout.trim())).toEqual({ signedIn: null, creditsOff: false, reason: "credits_unconfirmed" });
    expect(await runCli(usageCli, [userInfo().username, fixture.home, fixture.agyPath], fixture)).toMatchObject({ code: 1, stdout: "" });
    await writeFile(file, saved);
  }
  expect(await launches(fixture)).toEqual([]);
});
