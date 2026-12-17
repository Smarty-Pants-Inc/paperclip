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

/** Authorization belongs to the gateway; this composer never selects recipients. */
export function composeConnectionInstructions(
  sources: InstructionSource[],
  omissions: ReadonlyArray<Pick<ToolConnection, "id" | "name"> & { reason: string }> = [],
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
  const sections: string[] = [];
  if (blocks.length) {
    sections.push(`## Connection instructions\n\nThe following instructions apply to your authorized connections. Use their assigned tools and follow the current task and tool permissions.\n\n${blocks.join("\n\n---\n\n")}`);
  }
  if (omissions.length) {
    const notices = omissions.toSorted((a, b) => a.id.localeCompare(b.id)).map(({ name, reason }) =>
      `- ${JSON.stringify(name)}: ${reason}`,
    );
    sections.push(`## Unavailable connection instructions\n\n${notices.join("\n")}`);
  }
  if (!sections.length) return null;
  return instructionSnapshot(sections.join("\n\n"));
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

/** The run's notice for a permitted connection its low-trust boundary does not allow. */
function connectionLeftOutForTrustNotice(): string {
  return "left out of this run because the run is under a low-trust review boundary that does not allow it. "
    + "Its tools are not in this run, and requesting the connection will not add them.";
}

/** Freeze server-owned delivery for this turn, overwriting untrusted wake/config fields. */
export async function prepareConnectionInstructionDelivery(input: {
  resolve: () => Promise<ConnectionInstructionsSnapshot | null>;
  leftOutForHealth?: ReadonlyArray<Pick<ToolConnection, "name" | "healthStatus" | "healthMessage">>;
  leftOutForTrust?: ReadonlyArray<Pick<ToolConnection, "name">>;
  context: Record<string, unknown>;
  config: Record<string, unknown>;
  native: boolean;
}): Promise<Record<string, unknown>> {
  const snapshot = await input.resolve();
  const wake = input.context.paperclipWake;
  // Only standing instructions identify the native session. Health changes belong
  // to this turn's wake; legacy adapters also read the combined text directly.
  let turn = input.native ? null : snapshot;
  if (input.leftOutForHealth?.length || input.leftOutForTrust?.length) {
    const notices = [
      ...(input.leftOutForTrust ?? []).map(({ name }) => `- ${JSON.stringify(name)}: ${connectionLeftOutForTrustNotice()}`),
      ...(input.leftOutForHealth ?? []).map(({ name, healthStatus, healthMessage }) =>
        `- ${JSON.stringify(name)}: ${connectionLeftOutForHealthNotice(healthStatus, healthMessage)}`),
    ];
    turn = instructionSnapshot([turn?.text, `## Connections left out of this run\n\n${notices.join("\n")}`].filter(Boolean).join("\n\n"));
  }
  input.context.connectionInstructions = input.native ? snapshot : turn;
  input.context.paperclipWake = {
    ...(wake && typeof wake === "object" && !Array.isArray(wake) ? wake : {}),
    connectionInstructions: turn,
  };
  return { ...input.config, paperclipConnectionInstructions: snapshot };
}
