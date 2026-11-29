import { posix } from "node:path";
import { logger } from "../../middleware/logger.js";

/** The server process must be explicitly marked a development deployment before the TEST-only
 * development Pi launcher may be set. Any other deployment refuses to start with it set. */
export function assertDevPiLauncherAllowed(env: NodeJS.ProcessEnv = process.env): void {
  if (!env.PAPERCLIP_DEV_PI_LAUNCHER_PATH) return;
  if (env.PAPERCLIP_DEPLOYMENT_PURPOSE !== "development") {
    throw new Error("PAPERCLIP_DEV_PI_LAUNCHER_PATH is set, but this deployment is not marked PAPERCLIP_DEPLOYMENT_PURPOSE=development: refusing to start");
  }
}

/** TEST-only launcher selection. Read only the server process, never agent/lease env.
 * The guest still needs an admitted pack; no content/admission checks are skipped.
 * Existence is checked by ordinary runner spawn on the guest, not on this host.
 */
export function devPiLauncherPath(runId?: string): string | undefined {
  const path = process.env.PAPERCLIP_DEV_PI_LAUNCHER_PATH;
  if (!path) return undefined;
  assertDevPiLauncherAllowed();
  if (!posix.isAbsolute(path) || path.includes("\0")) {
    throw new Error("PAPERCLIP_DEV_PI_LAUNCHER_PATH must be an absolute sandbox launcher path");
  }
  logger.warn({ runId, dev_pi_launcher: true, piProxyPath: path }, "TEST-only development Pi launcher selected");
  return path;
}
