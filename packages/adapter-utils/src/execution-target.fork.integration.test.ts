import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import {
  adapterExecutionTargetSetupEnv,
  ensureAdapterExecutionTargetCommandResolvable,
  runAdapterExecutionTargetProcess,
  type AdapterExecutionTarget,
  type AdapterSandboxExecutionTarget,
  type AdapterSshExecutionTarget,
} from "./execution-target.js";
import { createSshCommandManagedRuntimeRunner } from "./ssh.js";

let root: string;
let sandbox: AdapterSandboxExecutionTarget;
let ssh: AdapterSshExecutionTarget;
let own: Record<string, string>;
let local: Record<string, string>;
let guest: Record<string, string>;

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), "adapter-guest-"));
  const home = join(root, "guest");
  await mkdir(home);
  own = { PATH: `${root}:/usr/bin:/bin`, HOME: root, PI_PROFILE: "guest" };
  local = { ...own, LOCAL_ONLY: "controller" };
  guest = { PATH: `${home}:/usr/bin:/bin`, HOME: home, PI_PROFILE: "guest" };
  vi.stubEnv("PATH", own.PATH);
  vi.stubEnv("HOME", own.HOME);
  const executable = (path: string, script: string) =>
    writeFile(path, "#!/bin/sh\n" + script + "\n", { mode: 0o700 });
  // Only the external ssh service is local: run the actual command and stdin
  // protocol in a clean guest shell without inheriting the controller's HOME.
  await executable(join(root, "ssh"), `for command do :; done
exec /usr/bin/env -i HOME='${home}' PATH=/usr/bin:/bin /bin/sh -c "$command"`);
  await writeFile(join(home, ".profile"), `export PATH='${guest.PATH}'\n`);
  for (const dir of [root, home]) {
    // Observe the environment of the actual command -v probe, not its caller.
    await executable(join(dir, "sh"), `if [ "$1" = -c ] && [ "$2" = "command -v 'probe-cli'" ]; then
  printf '%s\\n' "$PATH" "$HOME" "$PI_PROFILE" "$LOCAL_ONLY" >> '${root}/checked'
fi
exec /bin/sh "$@"`);
    await executable(join(dir, "probe-cli"), `[ "$1" = --version ] || exit 2
printf '%s\\n' "$PATH" "$HOME" "$PI_PROFILE" "$LOCAL_ONLY"`);
  }
  const spec = { host: "127.0.0.1", port: 1, username: "guest", remoteWorkspacePath: root,
    remoteCwd: root, privateKey: null, knownHosts: null, strictHostKeyChecking: true };
  ssh = { kind: "remote", transport: "ssh", remoteCwd: root, spec };
  sandbox = { kind: "remote", transport: "sandbox", remoteCwd: root, timeoutMs: 10_000,
    runner: createSshCommandManagedRuntimeRunner({ spec }) };
});

afterEach(async () => {
  vi.unstubAllEnvs();
  await rm(root, { recursive: true, force: true });
});

const output = (env: Record<string, string>) => [env.PATH, env.HOME, env.PI_PROFILE, env.LOCAL_ONLY, ""].join("\n");

async function check(env: Record<string, string>, localEnv?: Record<string, string>) {
  await ensureAdapterExecutionTargetCommandResolvable("probe-cli", sandbox, root, env, { localEnv });
  return readFile(join(root, "checked"), "utf8");
}

async function probe(target: AdapterExecutionTarget | null, env: Record<string, string>) {
  const result = await runAdapterExecutionTargetProcess("probe", target, "probe-cli", ["--version"], {
    cwd: root, env, timeoutSec: 10, graceSec: 1, onLog: async () => {},
  });
  expect(result.exitCode).toBe(0);
  return result.stdout;
}

it("sandbox command check keeps explicit PATH and HOME", async () => {
  expect(await check(await adapterExecutionTargetSetupEnv(sandbox, own, local))).toBe(output(own));
});

it.each(["ssh", "sandbox"])("%s version probe keeps explicit PATH and HOME", async transport => {
  const target = transport === "ssh" ? ssh : sandbox;
  expect(await probe(target, await adapterExecutionTargetSetupEnv(target, own, local))).toBe(output(own));
});

it("checks the SSH client on the controller PATH, not the guest PATH", async () => {
  const env = await adapterExecutionTargetSetupEnv(ssh, { PATH: join(root, "guest") }, local);
  await ensureAdapterExecutionTargetCommandResolvable("probe-cli", ssh, root, env);
  const withClient = await adapterExecutionTargetSetupEnv(ssh, own, local);
  expect(await probe(ssh, withClient)).toBe(output(own));

  // Only the guest PATH still has ssh. The controller can find probe-cli
  // but must reject the missing client before it tries to launch anything.
  vi.stubEnv("PATH", join(root, "guest"));
  await expect(ensureAdapterExecutionTargetCommandResolvable("probe-cli", ssh, root, withClient))
    .rejects.toThrow('Command not found in PATH: "ssh"');
});

it("keeps explicit identity bindings when a separate localEnv is supplied", async () => {
  expect(await check(own, local)).toBe(output(own));
});

it("filters controller-equal identity entries on untagged checks and version probes", async () => {
  expect(await check(own)).toBe(output(guest));
  expect(await probe(sandbox, own)).toBe(output(guest));
});

it("passes the host-merged environment to a local process", async () => {
  const env = await adapterExecutionTargetSetupEnv(null, own, local);
  expect(env).toBe(local);
  expect(await probe(null, env)).toBe(output(local));
});
