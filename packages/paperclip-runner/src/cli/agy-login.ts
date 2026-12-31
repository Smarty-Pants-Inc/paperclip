import { randomUUID } from "node:crypto";
import { lstat, mkdir, realpath, rename, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { accountCommand, agyCreditsState, agyVersion, installedAgy, settings, type InstalledAgy } from "../drivers/acpx/agy-sign-in.js";

async function preference(home: string, directory: string, name: string) {
  const root = join(home, ".gemini");
  for (const path of [root, join(root, directory)]) {
    try { await mkdir(path, { mode: 0o700 }); }
    catch (error) { if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error; }
    if (await realpath(path) !== path) throw new Error("Invalid settings directory");
  }
  const path = join(root, directory, name);
  const before = await lstat(path).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== "ENOENT") throw error;
    return null;
  });
  const data: Record<string, unknown> = before ? await settings(path) : {};
  return { data, async save() {
    if (!before) {
      await writeFile(path, JSON.stringify(data, null, 2) + "\n", { flag: "wx", mode: 0o600 });
      return;
    }
    const current = await lstat(path);
    if (current.ino !== before.ino || current.ctimeMs !== before.ctimeMs) throw new Error("Settings changed");
    const staged = join(dirname(path), `.${name}.${randomUUID()}`);
    await writeFile(staged, JSON.stringify(data, null, 2) + "\n", { flag: "wx", mode: 0o600 });
    await rename(staged, path);
  } };
}

/** Only the explicit board action edits preferences. Never treat a missing or
 * malformed value as permission to spend, or replace unreadable settings. */
async function turnCreditsOff(home: string) {
  const cli = await preference(home, "antigravity-cli", "settings.json");
  const shared = await preference(home, "config", "config.json");
  const user = shared.data.userSettings;
  if (user !== undefined && (!user || typeof user !== "object" || Array.isArray(user))) throw new Error("Invalid user settings");
  cli.data.useG1Credits = false;
  shared.data.userSettings = { ...user, useAiCredits: false };
  // Send a fixed receipt only after each commit, before the next fallible
  // operation. Neither file contents nor provider output cross this boundary.
  await cli.save();
  process.stdout.write("useG1Credits\n");
  await shared.save();
  process.stdout.write("userSettings.useAiCredits\n");
}

/** agy can select a different session store in the presence of a user bus.
 * Do not contact, change or try to work around the bus. Report unknown. */
async function sessionBusPresent(path: string | undefined) {
  if (!path) return false;
  try { return (await lstat(path)).isSocket(); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    return false;
  }
}

async function runAgyLogin(agy: InstalledAgy, action: string) {
  if (action !== "status" && action !== "credits-off") throw new Error("Invalid account action");
  // Credits must be off before any agy launch, the version check included. The credits-off action writes both
  // preferences first. Otherwise the answer launches nothing and says whether credits are on or not confirmed off
  // (a missing, unreadable or invalid setting), so the board offers that action.
  if (action === "credits-off") await turnCreditsOff(agy.home);
  const credits = await agyCreditsState(agy.home);
  if (credits !== "off") {
    const reason = credits === "on" ? "credits_on" : "credits_unconfirmed";
    process.stdout.write(JSON.stringify({ signedIn: null, creditsOff: false, reason }) + "\n");
    return;
  }
  await agyVersion(agy);
  let signedIn: boolean | null = null;
  // Why the sign-in is unknown: the host user's session bus (the check is not run), or a check without a definite answer.
  let reason: "session_bus" | "status_unanswered" = "session_bus";
  const busPath = process.platform === "linux" ? `/run/user/${process.getuid!()}/bus` : undefined;
  if (!await sessionBusPresent(busPath)) {
    try {
      await accountCommand(agy, "status");
      signedIn = true;
    } catch (error) {
      const code = (error as { code?: string }).code;
      if (code !== "AGY_SIGN_IN_REQUIRED" && code !== "AGY_SIGN_IN_STATUS_UNKNOWN") throw error;
      signedIn = code === "AGY_SIGN_IN_REQUIRED" ? false : null;
      reason = "status_unanswered";
    }
  }
  const creditsOff = await agyCreditsState(agy.home) === "off";
  process.stdout.write(JSON.stringify({ signedIn, creditsOff, ...(signedIn === null ? { reason } : {}) }) + "\n");
}

const [action, osUser, home, agyPath] = process.argv.slice(2);
try {
  if (!action || !osUser || !home) throw new Error("Missing agy account");
  await runAgyLogin(await installedAgy(osUser, home, agyPath), action);
} catch {
  // Never forward provider output, settings, or account paths to the board.
  process.exitCode = 1;
}
