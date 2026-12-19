import { posix } from "node:path";
import { z } from "zod";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { aiConnectionMetadataSchema, type AiConnectionMetadata } from "@paperclipai/shared";
import { forbidden, unprocessable } from "../errors.js";

const assignments = z.array(z.object({
  companyId: z.string().uuid(),
  agentId: z.string().uuid(),
  agyOsUser: z.string().min(1),
  agyHome: z.string().max(4096).regex(/^\/[^\x00\r\n]+$/).refine(home => posix.resolve(home) === home),
  agyEnvironmentId: z.string().uuid().nullable(),
  agyPath: z.string().optional(),
  signInCommand: z.string().max(4096).regex(/^[\x20-\x7e]+$/).refine(line => line.trim().length > 0).optional(),
}).strict());

export type AgySignIn = Omit<z.infer<typeof assignments>[number], "companyId" | "agentId" | "signInCommand">;

export function agyAssignments(): z.infer<typeof assignments> {
  const configured = process.env.PAPERCLIP_AGY_SIGN_INS;
  if (!configured) return [];
  try { return assignments.parse(JSON.parse(configured)); }
  catch { throw unprocessable("Invalid PAPERCLIP_AGY_SIGN_INS configuration."); }
}

/** Neither a second SSH environment nor a different executable makes a new account. */
export function requireAgySignIn(companyId: string, agentId: string, selection: Omit<AgySignIn, "agyHome">): AgySignIn {
  const seats = agyAssignments();
  if (seats.length) {
    const seat = seats.find(s => s.companyId === companyId && s.agentId === agentId
      && s.agyOsUser === selection.agyOsUser && s.agyEnvironmentId === selection.agyEnvironmentId
      && s.agyPath === selection.agyPath);
    if (seat && !seats.some(s => s !== seat && (s.agyOsUser === seat.agyOsUser || s.agyHome === seat.agyHome))) {
      return { ...selection, agyHome: seat.agyHome };
    }
  }
  throw forbidden("This agy account and home must be assigned to this company, agent and execution target only.");
}

export function resolveAgySignIn(companyId: string, metadata: AiConnectionMetadata, agentId: string | undefined): AgySignIn {
  const { agyOsUser, agyEnvironmentId, agyPath } = metadata;
  if (!agyOsUser || agyEnvironmentId === undefined || !agentId || metadata.agyAgentId !== agentId) {
    throw forbidden("This agy sign-in is restricted to its assigned agent.");
  }
  return requireAgySignIn(companyId, agentId, { agyOsUser, agyEnvironmentId, agyPath });
}

/** Revocation must still work after an operator removes or changes an assignment. */
export function assertAgyInstalls(connection: { companyId: string; connectionPurpose: string; config: Record<string, unknown> },
  installs: readonly { targetType: string; targetId: string }[]) {
  if (connection.connectionPurpose !== "ai" || !installs.length) return;
  const ai = connection.config.ai;
  if (!ai || typeof ai !== "object" || !("agyOsUser" in ai)) return;
  const metadata = aiConnectionMetadataSchema.safeParse(ai).data;
  if (!metadata) throw unprocessable("Invalid agy connection. Create a new assignment.");
  if (installs.length !== 1 || installs[0]!.targetType !== "agent") {
    throw unprocessable("An agy sign-in can only be installed on its assigned agent.");
  }
  resolveAgySignIn(connection.companyId, metadata, installs[0]!.targetId);
}

export function assertAgyTarget(selection: AgySignIn, target: AdapterExecutionTarget | null | undefined): void {
  if (target?.kind === "remote"
    ? target.transport !== "ssh" || !selection.agyEnvironmentId || target.environmentId !== selection.agyEnvironmentId
    : selection.agyEnvironmentId !== null) {
    throw unprocessable("Use the local or SSH environment assigned to this agy sign-in.");
  }
}
