import { posix } from "node:path";
import { logger } from "../../middleware/logger.js";

/** TEST-only launcher selection. Read only the server process, never agent/lease env.
 * The guest still needs an admitted pack; no content/admission checks are skipped.
 * Existence is checked by ordinary runner spawn on the guest, not on this host.
 */
export function devPiLauncherPath(runId?: string): string | undefined {
  const path = process.env.PAPERCLIP_DEV_PI_LAUNCHER_PATH;
  if (!path) return undefined;
  if (!posix.isAbsolute(path) || path.includes("\0")) {
    throw new Error("PAPERCLIP_DEV_PI_LAUNCHER_PATH must be an absolute sandbox launcher path");
  }
  logger.warn({ runId, dev_pi_launcher: true, piProxyPath: path }, "TEST-only development Pi launcher selected");
  return path;
}
