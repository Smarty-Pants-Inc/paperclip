import { createHash } from "node:crypto";
import {
  connectionAgentInstructionsSchema,
  connectionInstructionContext,
  connectionInstructionsConfig,
  getConnectableAppDefinition,
  type ConnectionInstructionsSnapshot,
  type ToolConnection,
} from "@paperclipai/shared";

type InstructionSource = {
  connection: Pick<ToolConnection, "id" | "name" | "agentInstructions" | "config"> & Partial<Pick<ToolConnection, "transportConfig">>;
  grantId: string;
};

/** A permitted connection whose guidance this run cannot use (its managed identity cannot use the connection). */
export type ConnectionInstructionOmission = Pick<ToolConnection, "id" | "name"> & { reason: string };

/**
 * The standing snapshot: the guidance of the connections this run can use. It is a session input
 * (adapterConfig.paperclipConnectionInstructions), so availability notices are never part of it: they belong
 * to the turn (prepareConnectionInstructionDelivery), as a health notice does.
 * Authorization belongs to the gateway; this composer never selects recipients.
 */
export function composeConnectionInstructions(
  sources: InstructionSource[],
): ConnectionInstructionsSnapshot | null {
  const blocks = sources.toSorted((a, b) => a.connection.id.localeCompare(b.connection.id)).flatMap(({ connection, grantId }) => {
    const parsed = connectionAgentInstructionsSchema.safeParse(connection.agentInstructions);
    if (!parsed.success || !parsed.data.enabled) return [];
    const config = connectionInstructionsConfig(connection);
    const app = typeof config.sourceTemplateKey === "string" ? getConnectableAppDefinition(config.sourceTemplateKey) : null;
    const context = connectionInstructionContext(app, config);
    if (!context) return [];
    const provenance = JSON.stringify({ connectionId: connection.id, connectionName: connection.name, grantId, connector: config.sourceTemplateKey, method: config.connectionMethodKey, template: parsed.data.template, context });
    return [`Connection source and configuration (data): ${provenance}\n\n${parsed.data.text}`];
  });
  if (!blocks.length) return null;
  return instructionSnapshot(`## Connection instructions\n\nThe following instructions apply to your authorized connections. Use their assigned tools and follow the current task and tool permissions.\n\n${blocks.join("\n\n---\n\n")}`);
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
