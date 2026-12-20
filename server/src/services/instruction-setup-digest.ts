import { createHash } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { agents, type Db } from "@paperclipai/db";
import {
  agentInstructionsBundleMode,
  agentInstructionsService,
  deriveBundleState,
  type AgentLike,
} from "./agent-instructions.js";
import { agentInstructionRevisionService } from "./agent-instruction-revisions.js";
import {
  INSTRUCTION_ENTRY_MISSING_REASON,
  isInstructionEntryMissingFailure,
} from "./configuration-incomplete.js";

type DigestAgent = AgentLike & { adapterType?: string | null };
type RunFailure = {
  error?: string | null;
  errorCode?: string | null;
  resultJson?: unknown;
};

function sha256(value: string | Buffer): string {
  return createHash("sha256").update(value).digest("hex");
}

function canonical(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value as Record<string, unknown>)
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([key, entry]) => [key, canonical(entry)]),
    );
  }
  return value;
}

/**
 * A stable digest of the agent setup that decides whether its configured
 * instruction entry can be materialized: adapter configuration, bundle
 * selection, and the exact files/revision the runtime would receive.
 */
export async function readInstructionSetupDigest(db: Db, agent: DigestAgent): Promise<string> {
  const state = deriveBundleState(agent);
  const isManaged = agentInstructionsBundleMode(agent) === "managed";
  let exportedFiles: Record<string, string> = {};
  try {
    exportedFiles = (await agentInstructionsService(db).exportFiles(agent, { rejectSymlinks: true })).files;
  } catch {
    // The digest still distinguishes the configuration and revision state.
  }
  let current: Awaited<ReturnType<ReturnType<typeof agentInstructionRevisionService>["readCommittedForRuntime"]>> = null;
  if (isManaged) {
    current = await agentInstructionRevisionService(db)
      .readCommittedForRuntime({ companyId: agent.companyId, agentId: agent.id })
      .catch(() => null);
  }
  const files = { ...exportedFiles };
  if (current) files[current.revision.entryFile] = current.content;
  return sha256(JSON.stringify(canonical({
    adapterType: agent.adapterType ?? null,
    adapterConfig: agent.adapterConfig ?? null,
    mode: state.mode,
    entryFile: state.entryFile,
    rootPath: state.rootPath ?? null,
    revision: current
      ? {
          entryFile: current.revision.entryFile,
          contentHash: sha256(current.content),
        }
      : null,
    files: Object.entries(files)
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([relativePath, content]) => [relativePath, sha256(content)]),
  })));
}

function recordedInstructionSetupDigest(resultJson: unknown): string | null {
  if (!resultJson || typeof resultJson !== "object" || Array.isArray(resultJson)) return null;
  const configuration = (resultJson as Record<string, unknown>).configurationIncomplete;
  if (!configuration || typeof configuration !== "object" || Array.isArray(configuration)) return null;
  const digest = (configuration as Record<string, unknown>).setupDigest;
  return typeof digest === "string" && digest.length > 0 ? digest : null;
}

async function instructionEntryCurrentlyPresent(db: Db, agent: DigestAgent): Promise<boolean> {
  if (agentInstructionsBundleMode(agent) === "managed") {
    const current = await agentInstructionRevisionService(db)
      .readCommittedForRuntime({ companyId: agent.companyId, agentId: agent.id })
      .catch(() => null);
    if (current) return true;
  }
  const bundle = await agentInstructionsService(db).getBundle(agent).catch(() => null);
  return Boolean(bundle?.files.some((file) => file.path === bundle.entryFile && !file.virtual));
}

/**
 * True when `run` stopped on the missing instruction entry permanent setup
 * error and the agent's setup is still unchanged. A legacy failure without a
 * recorded digest counts as unchanged while its entry is still missing.
 */
export async function instructionSetupUnchangedSinceRun(
  db: Db,
  input: { companyId: string; agentId: string; run: RunFailure },
): Promise<boolean> {
  if (!isInstructionEntryMissingFailure(input.run)) return false;
  const [agent] = await db
    .select({
      id: agents.id,
      companyId: agents.companyId,
      name: agents.name,
      adapterType: agents.adapterType,
      adapterConfig: agents.adapterConfig,
    })
    .from(agents)
    .where(and(eq(agents.companyId, input.companyId), eq(agents.id, input.agentId)))
    .limit(1);
  if (!agent) return false;
  const recorded = recordedInstructionSetupDigest(input.run.resultJson);
  if (recorded) return (await readInstructionSetupDigest(db, agent)) === recorded;
  return !(await instructionEntryCurrentlyPresent(db, agent));
}

export { INSTRUCTION_ENTRY_MISSING_REASON };
