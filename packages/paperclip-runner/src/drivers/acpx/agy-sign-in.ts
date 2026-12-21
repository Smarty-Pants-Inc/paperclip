import { createHash } from "node:crypto";
import type { ChildProcessWithoutNullStreams } from "node:child_process";
import { constants } from "node:fs";
import { open, realpath } from "node:fs/promises";
import { userInfo } from "node:os";
import { isAbsolute, join } from "node:path";
import { AntigravitySavedStateIncompatibleError } from "./antigravity-admission.js";
import { MAX_ACPX_RUNTIME_EXECUTABLE_BYTES } from "./private-snapshot.js";
import { retireAntigravityProcess } from "./antigravity-process.js";
import { openInstalledNativeCommand, type VerifiedAcpxCommandLease, type VerifiedAcpxInstallation } from "./installation-integrity.js";

export const AGY_OS_USER = "PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER";
export const AGY_OS_HOME = "PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME";

function refusal(code: string, message: string): Error {
  return Object.assign(new Error(`${code}: ${message}`), { code, retryable: false });
}

/** Resolve on the execution host, never from the controller's HOME or task env. */
export function agyAccountHome(osUser: string, assignedHome: string | undefined): string {
  const account = userInfo();
  if (account.username !== osUser || account.homedir !== assignedHome || !isAbsolute(account.homedir) || account.homedir === "/") {
    throw refusal("AGY_ACCOUNT_MISMATCH", "Run Antigravity as the OS user with the home assigned to this connection.");
  }
  return account.homedir;
}

export async function settings(file: string): Promise<Record<string, unknown>> {
  if (await realpath(file) !== file) throw new Error("Invalid agy settings path");
  const handle = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const info = await handle.stat();
    if (!info.isFile() || info.nlink !== 1 || info.uid !== process.getuid?.() || info.size > 1024 * 1024) {
      throw new Error("Invalid agy settings file");
    }
    const parsed = JSON.parse(await handle.readFile("utf8"));
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("Invalid agy settings");
    return parsed;
  } finally { await handle.close(); }
}

/** Runner-owned launch policy. --settings is a top-level override, not an `acp` flag. */
export function agyAcpArguments(args: readonly string[] = []): readonly string[] {
  return ["--settings", '{"useG1Credits":false}', "acp", ...args];
}

export type AgyCreditsState = "off" | "on" | "unconfirmed";

/** Google documents useG1Credits as off by default and drops default-valued keys from settings.json at startup
 * (https://antigravity.google/docs/settings, read 2026-12-21). So an omitted useG1Credits is off for a check that gates
 * no model request (no ACP command) and for an ACP command with the sealed override. An ACP command without that
 * override still needs the explicit false, in case a later agy changes the default. The shared
 * userSettings.useAiCredits must always be explicitly false. `on` is an explicit true; anything else unread, invalid or
 * missing is `unconfirmed`. */
export async function agyCreditsState(home: string, command?: VerifiedAcpxCommandLease): Promise<AgyCreditsState> {
  // Never echo account file contents or a parse error.
  const read = (path: string) => settings(path).then(value => value, () => null);
  const root = join(home, ".gemini");
  const cli = await read(join(root, "antigravity-cli", "settings.json"));
  const config = await read(join(root, "config", "config.json"));
  const shared = config?.userSettings;
  const useAiCredits = shared && typeof shared === "object" && !Array.isArray(shared)
    ? (shared as Record<string, unknown>).useAiCredits : undefined;
  if (cli?.useG1Credits === true || useAiCredits === true) return "on";
  if (!cli || useAiCredits !== false) return "unconfirmed";
  const args = command?.fixedArguments;
  const defaultApplies = !command || agyAcpArguments().every((arg, i) => args?.[i] === arg);
  return cli.useG1Credits === false || (!Object.hasOwn(cli, "useG1Credits") && defaultApplies) ? "off" : "unconfirmed";
}

export async function assertAgyCreditsOff(home: string, command?: VerifiedAcpxCommandLease): Promise<void> {
  if (await agyCreditsState(home, command) === "off") return;
  throw refusal("AGY_CREDITS_NOT_OFF", "Check the signed-in user's settings. Antigravity requires useG1Credits and userSettings.useAiCredits off.");
}

export interface InstalledAgy {
  osUser: string;
  home: string;
  path: string;
  sha256: string;
  size: number;
}

/** Bind the account's hand-installed executable, not a pack copy or a PATH lookup. */
export async function installedAgy(osUser: string, assignedHome: string | undefined, agyPath?: string): Promise<InstalledAgy> {
  const home = agyAccountHome(osUser, assignedHome);
  if (await realpath(home).catch(() => null) !== home) {
    throw refusal("AGY_ACCOUNT_MISMATCH", "The assigned agy home must be the OS user's canonical home.");
  }
  const path = agyPath ?? join(home, ".local/bin/agy");
  if (!isAbsolute(path) || await realpath(path) !== path) throw new Error("Invalid installed agy path.");
  const file = await open(path, constants.O_RDONLY | constants.O_NONBLOCK | constants.O_NOFOLLOW);
  try {
    const info = await file.stat();
    if (!info.isFile() || info.nlink !== 1 || !(info.mode & 0o111) || (info.mode & 0o022)
      || (info.uid !== process.getuid?.() && info.uid !== 0) || info.size > MAX_ACPX_RUNTIME_EXECUTABLE_BYTES) {
      throw new Error("The configured agy must be an executable installed by the account owner or root.");
    }
    const digest = createHash("sha256");
    for await (const bytes of file.createReadStream({ autoClose: false, highWaterMark: 1024 * 1024 })) digest.update(bytes);
    return { osUser, home, path, size: info.size, sha256: digest.digest("hex") };
  } finally { await file.close(); }
}

export function agyInstallation(agy: InstalledAgy, args: () => string[]): VerifiedAcpxInstallation {
  return {
    commandDigest: `sha256:${agy.sha256}`,
    agentServerPackageJsonPath: null, agentRuntimePackageJsonPath: null,
    async openCommand(options) {
      options?.signal?.throwIfAborted();
      return openInstalledNativeCommand(agy.path, agy.sha256, agy.size, agyAcpArguments(args()));
    },
  };
}

export async function assertSameAgy(agy: InstalledAgy): Promise<void> {
  const current = await installedAgy(agy.osUser, agy.home, agy.path);
  if (current.sha256 !== agy.sha256 || current.home !== agy.home) {
    throw new AntigravitySavedStateIncompatibleError("agy binary changed: fresh session");
  }
}

export async function agyVersion(agy: InstalledAgy, signal?: AbortSignal): Promise<string> {
  const version = (await accountCommand(agy, "version", signal)).trim();
  const parts = /^(\d+)\.(\d+)\.(\d+)$/.exec(version);
  if (!parts || Number(parts[1]) < 1 || (Number(parts[1]) === 1 && (Number(parts[2]) < 5
    || (Number(parts[2]) === 5 && Number(parts[3]) < 31)))) {
    throw refusal("AGY_VERSION_UNSUPPORTED", "Install agy 1.5.31 or later on this host.");
  }
  return version;
}

export async function runAgyAccountCommand(osUser: string, home: string, command: "status" | "usage", signal?: AbortSignal, agyPath?: string): Promise<string> {
  const agy = await installedAgy(osUser, home, agyPath);
  await assertAgyCreditsOff(agy.home);
  await agyVersion(agy, signal);
  return accountCommand(agy, command, signal);
}

export async function checkAgySignIn(agy: InstalledAgy, signal?: AbortSignal, command?: VerifiedAcpxCommandLease): Promise<string> {
  await assertAgyCreditsOff(agy.home, command);
  const version = await agyVersion(agy, signal);
  await accountCommand(agy, "status", signal, command);
  return version;
}

/** Never capture login output or stderr. All commands use the same descriptor check as ACP. */
export async function accountCommand(agy: InstalledAgy, command: "status" | "usage" | "version", signal?: AbortSignal, acpLease?: VerifiedAcpxCommandLease): Promise<string> {
  // Status and usage launches are never allowed before the credits check.
  if (command !== "version") await assertAgyCreditsOff(agy.home, acpLease);
  const args = command === "version" ? ["--version"] : command === "status" ? ["login", "--status"] : ["usage", "--json"];
  const { home } = agy;
  const lease = await openInstalledNativeCommand(agy.path, agy.sha256, agy.size, args);
  try {
    signal?.throwIfAborted();
    const child = lease.spawn([], { cwd: home, env: {
      HOME: home, GEMINI_HOME: home, PATH: "/usr/bin:/bin", BROWSER: "/usr/bin/true",
      AGY_CLI_DISABLE_AUTO_UPDATE: "true", NO_COLOR: "1",
    } }) as ChildProcessWithoutNullStreams;
    const closed = new Promise<void>(resolve => child.once("close", () => resolve()));
    const deadline = AbortSignal.timeout(15_000);
    const abort = signal ? AbortSignal.any([signal, deadline]) : deadline;
    const maxOutput = 256 * 1024;
    const chunks: Buffer[] = [];
    let size = 0;
    child.stderr.resume();
    if (command === "status") child.stdout.resume();
    else child.stdout.on("data", (chunk: Buffer) => {
      size += chunk.length;
      if (size <= maxOutput) chunks.push(chunk);
    });
    let failed = false;
    child.once("error", () => { failed = true; });
    child.stdin.end();
    let cancel!: () => void;
    const stopped = new Promise<void>(resolve => { cancel = resolve; });
    abort.addEventListener("abort", cancel, { once: true });
    try {
      if (!abort.aborted) await Promise.race([closed, stopped]);
      if (abort.aborted) await retireAntigravityProcess(child, closed);
    } finally { abort.removeEventListener("abort", cancel); }
    if (failed || abort.aborted || child.exitCode !== 0 || size > maxOutput) {
      if (command === "version") throw refusal("AGY_VERSION_UNAVAILABLE", "Could not verify the installed agy version.");
      if (command === "status") {
        // Google documents `agy login --status` as exiting 0 when signed in and 1 otherwise. Only that definite 1,
        // from a check that started and ended by itself, says the account is signed out. A cancelled run stops here;
        // a timeout, a spawn failure or any other ending says nothing about the account and stays retryable.
        signal?.throwIfAborted();
        if (!failed && !deadline.aborted && child.exitCode === 1) {
          throw refusal("AGY_SIGN_IN_REQUIRED", "Antigravity sign-in is required on this host.");
        }
        throw Object.assign(new Error("AGY_SIGN_IN_STATUS_UNKNOWN: Could not confirm the Antigravity sign-in on this host."),
          { code: "AGY_SIGN_IN_STATUS_UNKNOWN", retryable: true });
      }
      throw new Error("Antigravity usage is unavailable.");
    }
    return Buffer.concat(chunks).toString("utf8");
  } finally { await lease.close(); }
}
