import { createHash } from "node:crypto";
import { and, eq, gt, inArray } from "drizzle-orm";
import { activityLog, heartbeatRuns, toolConnections, type Db } from "@paperclipai/db";
import {
  connectionAgentInstructionsSchema,
  connectionInstructionContext,
  connectionInstructionsConfig,
  getConnectableAppDefinition,
  type ConnectionInstructionsSnapshot,
  type ToolConnection,
} from "@paperclipai/shared";

export type InstructionSource = {
  connection: Pick<ToolConnection, "id" | "name" | "agentInstructions" | "config"> & Partial<Pick<ToolConnection, "transportConfig">>;
  grantId: string;
};

const CONNECTION_INSTRUCTIONS_HEADER = "## Connection instructions\n\nThe following instructions apply to your authorized connections. Use their assigned tools and follow the current task and tool permissions.";
const CONNECTION_INSTRUCTION_BLOCK_PREFIX = "Connection source and configuration (data): ";

/** A permitted connection whose guidance this run cannot use (its managed identity cannot use the connection). */
export type ConnectionInstructionOmission = Pick<ToolConnection, "id" | "name"> & { reason: string };

/** Internal Pi checkpoint authority: either legacy notice omissions or an exact change of available sources. */
export type ConnectionAvailability = {
  from: string | null; to: string | null;
  removed: readonly (readonly [string, string, string])[];
  added: readonly (readonly [string, string, string])[];
};
export type ConnectionReplay = ConnectionInstructionOmission | { availability: ConnectionAvailability };

/** Authorization belongs to the gateway; this composer never selects recipients. */
export function connectionInstructionBlock({ connection, grantId }: InstructionSource) {
  const parsed = connectionAgentInstructionsSchema.safeParse(connection.agentInstructions);
  if (!parsed.success || !parsed.data.enabled) return null;
  const config = connectionInstructionsConfig(connection);
  const app = typeof config.sourceTemplateKey === "string" ? getConnectableAppDefinition(config.sourceTemplateKey) : null;
  const context = connectionInstructionContext(app, config);
  if (!context) return null;
  const provenance = JSON.stringify({ connectionId: connection.id, connectionName: connection.name, grantId, connector: config.sourceTemplateKey, method: config.connectionMethodKey, template: parsed.data.template, context });
  return `${CONNECTION_INSTRUCTION_BLOCK_PREFIX}${provenance}\n\n${parsed.data.text}`;
}

/** Fork: the notes a snapshot holds, by their connections' ids, for a notice of what changed; it decides nothing. A note may hold the words
 * that begin a block, so a block begins only after the header or a divider, with a line that names its connection. */
export function connectionNotes(snapshot: string | null | undefined): Map<string, { name: string; text: string }> {
  const notes = new Map<string, { name: string; text: string }>();
  const start = `${CONNECTION_INSTRUCTIONS_HEADER}\n\n${CONNECTION_INSTRUCTION_BLOCK_PREFIX}`, divider = `\n\n---\n\n${CONNECTION_INSTRUCTION_BLOCK_PREFIX}`;
  const at = snapshot?.indexOf(start) ?? -1;
  if (!snapshot || at < 0) return notes;
  let last: string | null = null;
  for (const part of snapshot.slice(at + start.length).split(divider)) {
    const [line, ...text] = part.split("\n\n");
    let source: { connectionId?: unknown; connectionName?: unknown } | null = null;
    try { source = JSON.parse(line!); } catch { /* the words of a note */ }
    const id = source?.connectionId, name = source?.connectionName;
    if (text.length && typeof id === "string" && typeof name === "string") {
      notes.set(id, { name, text: text.join("\n\n") });
      last = id;
    } else if (last !== null) notes.get(last)!.text += divider + part;
  }
  return notes;
}

/** Standing guidance identifies the session; availability and health notices belong only to this turn. */
export function composeConnectionInstructions(sources: InstructionSource[]): ConnectionInstructionsSnapshot | null {
  const blocks = sources.toSorted((a, b) => a.connection.id.localeCompare(b.connection.id))
    .map(connectionInstructionBlock).filter(Boolean);
  if (!blocks.length) return null;
  return instructionSnapshot(`${CONNECTION_INSTRUCTIONS_HEADER}\n\n${blocks.join("\n\n---\n\n")}`);
}

/** Compare whole, freshly rendered blocks, not delimiters in administrator-written guidance. Connector resources are independent. */
export function matchingConnectionSources(snapshot: ConnectionInstructionsSnapshot | null, sources: InstructionSource[]) {
  const text = snapshot?.text ?? "";
  if (snapshot && instructionSnapshot(text).digest !== snapshot.digest) return null;
  const selected = sources.filter(source => {
    const block = connectionInstructionBlock(source);
    return block && deliveredConnectionInstructions(text, block);
  });
  const prefix = text.startsWith("## Assigned connector resources\n\n") ? text.split(`\n\n${CONNECTION_INSTRUCTIONS_HEADER}\n\n`, 1)[0]! : "";
  if ([prefix, composeConnectionInstructions(selected)?.text].filter(Boolean).join("\n\n") !== text) return null;
  return { prefix, ids: new Set(selected.map(source => source.connection.id)) };
}

/** A denied connection is not a discovery result. Name neither it nor its instructions in the wake. */
export function addUnavailableConnectionNotice(context: Record<string, unknown>) {
  const wake = context.paperclipWake as Record<string, unknown> | undefined;
  const prior = wake?.connectionInstructions as ConnectionInstructionsSnapshot | null;
  const note = "Some previously available connection guidance is unavailable this turn. Use only this turn's connections and skills.";
  if (prior?.text.includes(note)) return;
  context.paperclipWake = { ...wake, connectionInstructions: instructionSnapshot([prior?.text, note].filter(Boolean).join("\n\n")) };
}

/**
 * The standing snapshot as it was composed before notices moved to the turn, with the availability notice in it. Only a
 * compatibility candidate for sessions saved then (session preparation); also this turn's combined text.
 */
export function connectionInstructionsWithUnavailableNotice(
  standing: ConnectionInstructionsSnapshot | null,
  omissions: ReadonlyArray<ConnectionInstructionOmission>,
): ConnectionInstructionsSnapshot | null {
  const notice = unavailableConnectionInstructionsNotice(omissions);
  return notice ? instructionSnapshot([standing?.text, notice].filter(Boolean).join("\n\n")) : standing;
}

/**
 * The omissions a session saved under the previous composition can be trusted to name. Its notice names each connection by
 * name only ('- "name": reason'), and Paperclip keeps no per-run record of the omitted connection ids. A name means the same
 * connection only when it is the company's only connection with that name in any status (an archived connection keeps its
 * name, so a replacement shows as a second row), that connection existed before the saved run, and no logged write that can
 * rename it touched it since. Returns this run's omissions when every one is verified, else none: the session then starts
 * over, as before this change.
 */
export async function verifiedLegacyNoticeOmissions(db: Db, input: {
  companyId: string;
  omissions: ReadonlyArray<ConnectionInstructionOmission>;
  savedRunId: string | null | undefined;
}): Promise<ConnectionInstructionOmission[]> {
  if (!input.omissions.length || !input.savedRunId) return [];
  const [saved] = await db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, input.savedRunId), eq(heartbeatRuns.companyId, input.companyId))).limit(1);
  if (!saved) return [];
  const named = await db.select({ id: toolConnections.id, name: toolConnections.name, createdAt: toolConnections.createdAt })
    .from(toolConnections).where(and(eq(toolConnections.companyId, input.companyId),
      inArray(toolConnections.name, [...new Set(input.omissions.map(({ name }) => name))])));
  const verified = input.omissions.every(({ id, name }) => {
    const holders = named.filter(row => row.name === name);
    return holders.length === 1 && holders[0]!.id === id && holders[0]!.createdAt <= saved.createdAt;
  });
  if (!verified) return [];
  // No name history exists. A rename happens only through a logged write of the matched row itself: an edit
  // (routes/tool-access.ts PATCH logs tool_connection.updated) or a reconnect or connect that rewrites the row
  // (tool_app.reconnected, tool_app.connected). Health and catalog writes touch only health fields and updatedAt
  // (writeToolConnectionHealthChange), so neither updatedAt nor an unrelated connection's edit counts.
  const [updated] = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, input.companyId),
    inArray(activityLog.action, ["tool_connection.updated", "tool_app.reconnected", "tool_app.connected"]),
    inArray(activityLog.entityId, input.omissions.map(({ id }) => id)), gt(activityLog.createdAt, saved.createdAt))).limit(1);
  return updated ? [] : [...input.omissions];
}

/** This turn's notice naming the connections whose guidance the run's identity cannot use. */
function unavailableConnectionInstructionsNotice(omissions: ReadonlyArray<ConnectionInstructionOmission>): string | null {
  if (!omissions.length) return null;
  const notices = omissions.toSorted((a, b) => a.id.localeCompare(b.id)).map(({ name, reason }) =>
    `- ${JSON.stringify(name)}: ${reason}`,
  );
  return `## Unavailable connection instructions\n\n${notices.join("\n")}`;
}

function instructionSnapshot(text: string): ConnectionInstructionsSnapshot {
  return { text, digest: createHash("sha256").update(text).digest("hex") };
}

/** The run's notice for a permitted connection the left-out rule dropped for its health at run start. */
function connectionLeftOutForHealthNotice(healthStatus: string, healthMessage?: string | null): string {
  const message = healthMessage?.trim();
  const shown = message && message.length > 200 ? `${message.slice(0, 199)}…` : message;
  return `left out of this run because its health read ${healthStatus} at run start${shown ? ` (${JSON.stringify(shown)})` : ""}. `
    + "Its tools are not in this run. If connections_search now reports it ready, call connection_request for it; "
    + "a continuation with its tools is queued.";
}

/** Match the whole rendered block, including grant and projection, independently
 * of other connections added to the run. A prefix of older guidance is insufficient. */
export function deliveredConnectionInstructions(delivered: string, required: string) {
  const block = "\n\n" + required;
  return delivered.endsWith(block) || delivered.includes(block + "\n\n---\n\nConnection source and configuration (data): ");
}

/** Freeze server-owned delivery for this turn, overwriting untrusted wake/config fields. */
export async function prepareConnectionInstructionDelivery(input: {
  resolve: () => Promise<ConnectionInstructionsSnapshot | null>;
  /** Connections whose guidance this run's identity cannot use: told in this turn, never in the standing snapshot. */
  unavailable?: ReadonlyArray<ConnectionInstructionOmission>;
  leftOutForHealth?: ReadonlyArray<Pick<ToolConnection, "name" | "healthStatus" | "healthMessage">>;
  context: Record<string, unknown>;
  config: Record<string, unknown>;
  native: boolean;
}): Promise<Record<string, unknown>> {
  const snapshot = await input.resolve();
  const wake = input.context.paperclipWake;
  // Only standing instructions identify the native session. Availability (an identity that cannot use a
  // connection) and health changes belong to this turn's wake; legacy adapters also read the combined text directly.
  let turn = connectionInstructionsWithUnavailableNotice(input.native ? null : snapshot, input.unavailable ?? []);
  if (input.leftOutForHealth?.length) {
    const notices = input.leftOutForHealth.map(({ name, healthStatus, healthMessage }) =>
      `- ${JSON.stringify(name)}: ${connectionLeftOutForHealthNotice(healthStatus, healthMessage)}`);
    turn = instructionSnapshot([turn?.text, `## Connections left out of this run\n\n${notices.join("\n")}`].filter(Boolean).join("\n\n"));
  }
  input.context.connectionInstructions = input.native ? snapshot : turn;
  input.context.paperclipWake = {
    ...(wake && typeof wake === "object" && !Array.isArray(wake) ? wake : {}),
    connectionInstructions: turn,
  };
  return { ...input.config, paperclipConnectionInstructions: snapshot };
}
