import type { ChildProcessWithoutNullStreams } from "node:child_process";
import { constants } from "node:fs";
import { open, realpath } from "node:fs/promises";
import { userInfo } from "node:os";
import { isAbsolute, join } from "node:path";
import { antigravityNativeDistributionSpec } from "./antigravity-installation.js";
import { retireAntigravityProcess } from "./antigravity-process.js";
import { verifyNativeAcpxInstallation } from "./installation-integrity.js";

export const AGY_OS_USER = "PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER";

/** Resolve on the execution host, never from the controller's HOME or task env. */
export function agyAccountHome(osUser: string): string {
  const account = userInfo();
  if (account.username !== osUser || !isAbsolute(account.homedir) || account.homedir === "/") {
    throw new Error("Run Antigravity as the OS user assigned to this connection.");
  }
  return account.homedir;
}

async function settings(file: string): Promise<Record<string, unknown>> {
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

/** Google documents sparse defaults. A missing default is not a positive read-back. */
export async function assertAgyCreditsOff(home: string): Promise<void> {
  try {
    const root = join(home, ".gemini");
    const cli = await settings(join(root, "antigravity-cli", "settings.json"));
    if (cli.useG1Credits === false) {
      // Older installations may also carry the shared app's credit preference.
      const config = await settings(join(root, "config", "config.json")).catch(error => {
        if (error.code === "ENOENT") return undefined;
        throw error;
      });
      const shared = config?.userSettings as Record<string, unknown> | undefined;
      if (shared?.useAiCredits === undefined || shared.useAiCredits === false) return;
    }
  } catch { /* Never echo account file contents or a parse error. */ }
  throw new Error("Antigravity requires useG1Credits: false and no enabled AI credit setting. Check the signed-in user's settings.");
}

/** Use the same sealed, pinned agy as ACP. Never capture login output or stderr. */
export async function runAgyAccountCommand(osUser: string, command: "status" | "usage", signal?: AbortSignal): Promise<string> {
  const home = agyAccountHome(osUser);
  const spec = antigravityNativeDistributionSpec();
  const installation = await verifyNativeAcpxInstallation({ ...spec,
    fixedArguments: command === "status" ? ["login", "--status"] : ["usage", "--json"],
  });
  const lease = await installation.openCommand({ signal });
  try {
    signal?.throwIfAborted();
    const child = lease.spawn([], { cwd: home, env: {
      HOME: home, GEMINI_HOME: home, PATH: "/usr/bin:/bin", BROWSER: "/usr/bin/true",
      AGY_CLI_DISABLE_AUTO_UPDATE: "1", NO_COLOR: "1",
    } }) as ChildProcessWithoutNullStreams;
    const closed = new Promise<void>(resolve => child.once("close", () => resolve()));
    const deadline = AbortSignal.timeout(15_000);
    const abort = signal ? AbortSignal.any([signal, deadline]) : deadline;
    const chunks: Buffer[] = [];
    let size = 0;
    child.stderr.resume();
    if (command === "status") child.stdout.resume();
    else child.stdout.on("data", (chunk: Buffer) => {
      size += chunk.length;
      if (size <= 1024 * 1024) chunks.push(chunk);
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
    if (failed || abort.aborted || child.exitCode !== 0 || size > 1024 * 1024) {
      throw new Error(command === "status" ? "Antigravity sign-in is required on this host." : "Antigravity usage is unavailable.");
    }
    return Buffer.concat(chunks).toString("utf8");
  } finally { await lease.close(); }
}
