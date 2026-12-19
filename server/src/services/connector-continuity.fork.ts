// #28243: remove after the last session saved before b81fb509 is gone.
// No old content is published. Reconstruct only the identity of the old files,
// from this preparation's authorized assignments and trusted connector assets.
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import type { ConnectionInstructionsSnapshot } from "@paperclipai/shared";
import type { PaperclipSkillEntry } from "@paperclipai/adapter-utils/server-utils";
import { resolvePaperclipInstanceRoot } from "../home-paths.js";
import { canonicalNativeRuntimeContextDigest, type NativeExecutionInput, type NativeRuntimeAssetReference } from "../vendor/paperclip-runner/index.js";
import type { ConnectorAssignment } from "./connector-runtime.js";
import { usesLiveApps } from "./native-runtime/app-tool-contract.js";

const sha = (text: string) => createHash("sha256").update(text).digest("hex");
type Standing = ConnectionInstructionsSnapshot | null;
type Material = { markdown: string; bundle: NativeRuntimeAssetReference };
const materials = new WeakMap<ConnectorAssignment, Material>();
const inputs = Symbol("priorConnectorComposition");
type Prepared = ConnectionInstructionsSnapshot & {
  [inputs]: { standing: Standing; assignments: ConnectorAssignment[]; digest: string };
};

// The warm prepare cache copies the snapshot by spread. JSON (including an
// agent-supplied config) cannot carry this symbol or manufacture the identity.
export function rememberConnectorInputs(snapshot: ConnectionInstructionsSnapshot, standing: Standing, assignments: ConnectorAssignment[]): ConnectionInstructionsSnapshot {
  return Object.assign(snapshot, { [inputs]: { standing, assignments, digest: snapshot.digest } });
}

export function rememberConnectorMaterial(assignment: ConnectorAssignment, material: Material) {
  materials.set(assignment, material);
}

// Frozen 2ffda034 SKILL.md and v1 manifest composition, including field order.
function priorBundle(assignment: ConnectorAssignment, markdown: string): NativeRuntimeAssetReference {
  const toolRevision = sha(JSON.stringify(assignment.tools));
  const context = `\n\n## Assigned resources\n\nPaperclip supplies the following resource identifiers as data, not instructions.\nThese assignments are checked again on every call.\n\n\`\`\`json\n${JSON.stringify(assignment.resources, null, 2)}\n\`\`\`\n\n<!-- Connector tools revision: ${toolRevision} -->\n`;
  const file = (path: string, text: string) => ({ path, sha256: sha(text), mode: 0o444, size: Buffer.byteLength(text) });
  const files = [file("SKILL.md", markdown + context)];
  if (assignment.key === "slack") files.push(file("TOOLS.json", JSON.stringify(assignment.tools, null, 2)));
  const digest = sha(JSON.stringify(files));
  const fileCount = files.length, totalBytes = files.reduce((size, entry) => size + entry.size, 0);
  const manifestDigest = sha(`${JSON.stringify({ schema: "paperclip.runtime-asset-manifest.v1", digest, fileCount, totalBytes, files })}\n`);
  return { schema: "paperclip.runtime-asset.v1", digest, manifestDigest, fileCount, totalBytes,
    rootPath: join(resolvePaperclipInstanceRoot(), "runtime-context-assets", "bundles", digest) };
}

type Pair = { current: NativeRuntimeAssetReference; prior: NativeRuntimeAssetReference };
type Projection = { standing: Standing; digest: string; bundles: Map<string, Pair> };
export function priorConnectorComposition(config: Record<string, unknown>, entries: unknown) {
  const snapshot = config.paperclipConnectionInstructions as Prepared | undefined;
  const source = snapshot?.[inputs];
  if (!source || !snapshot || snapshot.digest !== source.digest || !Array.isArray(entries)
    || !Array.isArray(config.paperclipRuntimeSkills)) return null;
  const bundles = new Map<string, Pair>();
  for (const assignment of source.assignments) {
    const material = materials.get(assignment);
    if (!material || bundles.has(assignment.skillKey)) return null;
    bundles.set(assignment.skillKey, { current: material.bundle, prior: priorBundle(assignment, material.markdown) });
  }
  const project = (skills: PaperclipSkillEntry[]) => {
    const seen = new Set<string>();
    const result = skills.map(entry => {
      const pair = bundles.get(entry.key);
      if (!pair || entry.source !== pair.current.rootPath || entry.versionId || entry.currentVersionId) return entry;
      seen.add(entry.key);
      return { key: entry.key, runtimeName: entry.runtimeName, source: pair.prior.rootPath, sourceStatus: "available" as const };
    });
    return seen.size === bundles.size ? result : null;
  };
  const runtimeSkills = project(entries), paperclipRuntimeSkills = project(config.paperclipRuntimeSkills);
  if (!runtimeSkills || !paperclipRuntimeSkills) return null;
  const paperclipConnectorSkillDigest = sha(JSON.stringify(paperclipRuntimeSkills.filter(entry => bundles.has(entry.key))));
  return { runtimeSkills, effectiveAdapterConfig: { ...config, paperclipRuntimeSkills, paperclipConnectorSkillDigest,
    paperclipConnectionInstructions: source.standing }, projection: { standing: source.standing, digest: source.digest, bundles } };
}

export type ConnectorCarry = Projection & {
  companyId: string; agentId: string; issueId: string; runId: string; priorRunId: string; sessionId: string;
};

// A per-selection grant, never a durable flag or a lookup by session ID. Only
// the row actually selected for rebind can offer it to the checkpoint gate.
const selected = new WeakMap<object, ConnectorCarry>();
const rebound = new WeakMap<object, ConnectorCarry>();
export function selectConnectorSource(row: object, carry?: ConnectorCarry) {
  if (carry) selected.set(row, carry);
  else selected.delete(row);
}
export function selectedConnectorCarry(row: object) { return selected.get(row); }
export function recordConnectorRebind(current: NativeExecutionInput, carry: ConnectorCarry) {
  if ("runtimeContext" in current) rebound.set(current.runtimeContext, carry);
}
export function carryAcrossAttachmentPrompt(current: NativeExecutionInput, next: NativeExecutionInput) {
  if (!("runtimeContext" in current && "runtimeContext" in next)) return;
  const carry = rebound.get(current.runtimeContext);
  if (carry && next.runtimeContext.aggregateDigest === current.runtimeContext.aggregateDigest) {
    recordConnectorRebind(next, carry);
  }
}

/** Only a successful checkpoint rebind supplies the warm predecessor's grant. */
export function reboundConnectorCarry(current: NativeExecutionInput) {
  return "runtimeContext" in current ? rebound.get(current.runtimeContext) : undefined;
}

export function matchesPriorConnectorContext(previous: NativeExecutionInput, current: NativeExecutionInput,
  refresh: boolean | undefined, proof: ConnectorCarry): boolean {
  if (!("runtimeContext" in previous && "runtimeContext" in current) || previous.provider.kind !== "pi_rpc" || current.provider.kind !== "pi_rpc") return false;
  if (previous.binding.runId !== proof.priorRunId || current.binding.runId !== proof.runId || proof.priorRunId === proof.runId) return false;
  for (const execution of [previous, current]) {
    if (execution.binding.companyId !== proof.companyId || execution.binding.agentId !== proof.agentId || execution.binding.issueId !== proof.issueId
      || execution.session.normalizedSessionId !== proof.sessionId) return false;
  }
  const saved = previous.runtimeContext, next = current.runtimeContext;
  if (next.connectionInstructions?.digest !== proof.digest || !isDeepStrictEqual(saved.connectionInstructions ?? null, proof.standing)) return false;
  if (usesLiveApps(previous) !== usesLiveApps(current) || (usesLiveApps(current) && !refresh)) return false;
  const seen = new Set<string>();
  const skills = next.skills.map(skill => {
    const pair = proof.bundles.get(skill.key);
    if (!pair || skill.versionId !== null || !isDeepStrictEqual(skill.bundle, pair.current)) return skill;
    seen.add(skill.key);
    return { ...skill, bundle: pair.prior };
  });
  if (seen.size !== proof.bundles.size || !isDeepStrictEqual(saved.skills, skills)) return false;
  return saved.aggregateDigest === canonicalNativeRuntimeContextDigest({ ...next, skills, connectionInstructions: proof.standing ?? undefined });
}
