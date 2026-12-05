import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { processRole } from "./process-role.js";
export type { StartedServer } from "./full-server.js";

/** Select before importing full boot: imports can themselves install work. */
export async function startServer(): Promise<import("./full-server.js").StartedServer> {
  if (processRole() === "board-read") {
    const { startBoardReadServer } = await import("./board-read-server.js");
    return startBoardReadServer();
  }
  const full = await import("./full-server.js");
  return full.startServer();
}

function isMainModule(metaUrl: string): boolean {
  const entry = process.argv[1];
  if (!entry) return false;
  try { return pathToFileURL(resolve(entry)).href === metaUrl; }
  catch { return false; }
}

if (isMainModule(import.meta.url)) {
  void startServer().catch(async (err) => {
    if (process.env.PAPERCLIP_PROCESS_ROLE === undefined || process.env.PAPERCLIP_PROCESS_ROLE === "full") {
      const full = await import("./full-server.js");
      await full.reportStartupFailure(err);
    } else {
      // Do not import instrumentation or full boot merely to report a refusal.
      console.error("Paperclip server failed to start", err);
    }
    process.exit(1);
  });
}
