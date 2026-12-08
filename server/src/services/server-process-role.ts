import { crossProcessWorkEnabled } from "./cross-process-work.js";

export function readServerProcessRole(): "api" | "controller" | undefined {
  if (!crossProcessWorkEnabled()) return undefined;
  const role = process.env.PAPERCLIP_SERVER_ROLE;
  if (role === undefined || role === "api" || role === "controller") return role;
  throw new Error("PAPERCLIP_SERVER_ROLE must be api or controller, or be left unset");
}

export function processMayOwnRuns(): boolean {
  return readServerProcessRole() !== "api";
}
