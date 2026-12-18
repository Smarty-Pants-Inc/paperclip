import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { forbidden, unprocessable } from "../errors.js";

export interface AgySignIn {
  agyOsUser: string;
  agyPath?: string;
  /** null means the local runner; an id names one company SSH environment. */
  agyEnvironmentId: string | null;
}

/** A connection manager cannot opt the server's own OS account into service. */
export function assertAgySignInAllowed(companyId: string, selection: AgySignIn): void {
  const configured = process.env.PAPERCLIP_AGY_SIGN_INS;
  if (configured) {
    let seats: unknown;
    try { seats = JSON.parse(configured); } catch { throw unprocessable("Invalid PAPERCLIP_AGY_SIGN_INS configuration."); }
    if (Array.isArray(seats) && seats.some(seat => seat?.companyId === companyId
      && seat.agyOsUser === selection.agyOsUser && seat.agyEnvironmentId === selection.agyEnvironmentId
      && seat.agyPath === selection.agyPath)) return;
  }
  throw forbidden("This agy sign-in is not assigned to this company and execution target.");
}

export function assertAgyTarget(selection: AgySignIn, target: AdapterExecutionTarget | null | undefined): void {
  if (target?.kind === "remote"
    ? target.transport !== "ssh" || !selection.agyEnvironmentId || target.environmentId !== selection.agyEnvironmentId
    : selection.agyEnvironmentId !== null) {
    throw unprocessable("Use the local or SSH environment assigned to this agy sign-in.");
  }
}
