import {
  DEFAULT_TRUST_PRESET,
  LOW_TRUST_REVIEW_PRESET,
  type LowTrustBoundary,
  type TrustPreset,
  lowTrustBoundarySchema,
  lowTrustReviewPresetPolicySchema,
  trustAuthorizationPolicySchema,
  trustPresetSchema,
} from "@paperclipai/shared";

type JsonRecord = Record<string, unknown>;

export const LOW_TRUST_ISSUE_ANCESTRY_MAX_DEPTH = 12;

export type TrustPresetPolicySource = "agent" | "project" | "admitted_project" | "workspace_source_project" | "issue" | "run";

export type ResolveCoreTrustPresetInput = {
  companyId: string;
  agent?: {
    companyId?: string | null;
    permissions?: unknown;
  } | null;
  project?: {
    companyId?: string | null;
    executionWorkspacePolicy?: unknown;
  } | null;
  /**
   * The project the run was admitted under, when it is not `project` (the task moved to another project afterwards).
   * Every project the run has belonged to applies on its own: a move can tighten the boundary, never drop one.
   */
  admittedProject?: {
    companyId?: string | null;
    executionWorkspacePolicy?: unknown;
  } | null;
  workspaceSourceProject?: {
    companyId?: string | null;
    executionWorkspacePolicy?: unknown;
  } | null;
  issue?: {
    companyId?: string | null;
    executionPolicy?: unknown;
  } | null;
  run?: {
    companyId?: string | null;
    executionPolicy?: unknown;
  } | null;
};

export const TRUST_PRESET_DENY_REASONS = [
  "unsupported_trust_preset",
  "invalid_authorization_policy",
  "invalid_low_trust_boundary",
  "cross_company_boundary",
  "conflicting_low_trust_boundary",
  "missing_low_trust_boundary_scope",
] as const;

export type TrustPresetDenyReason = (typeof TRUST_PRESET_DENY_REASONS)[number];

export const MISSING_LOW_TRUST_BOUNDARY_SCOPE_DETAIL =
  "Low-trust review requires a concrete project, root issue, or issue-id boundary.";

export type TrustPresetResolution =
  | {
    kind: "standard";
    preset: typeof DEFAULT_TRUST_PRESET;
    boundary: null;
    sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>>;
  }
  | {
    kind: "low_trust_review";
    preset: typeof LOW_TRUST_REVIEW_PRESET;
    /** Server-derived authority for this run's exact task; never a policy input. */
    humanDirectedIssueId?: string;
    boundary: LowTrustBoundary & { companyId: string };
    sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>>;
  }
  | {
    kind: "denied";
    reason: TrustPresetDenyReason;
    source: TrustPresetPolicySource | null;
    detail: string;
    sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>>;
  };

type ParsedPolicySource = {
  source: TrustPresetPolicySource;
  companyId: string | null;
  rawPolicy: JsonRecord | null;
  authorizationPolicy: JsonRecord | null;
  trustPreset: TrustPreset | null;
  boundary: LowTrustBoundary | null;
  impliesLowTrust: boolean;
};

function asRecord(value: unknown): JsonRecord | null {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? value as JsonRecord
    : null;
}

function deny(
  reason: TrustPresetDenyReason,
  source: TrustPresetPolicySource | null,
  detail: string,
  sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>>,
): TrustPresetResolution {
  return { kind: "denied", reason, source, detail, sourcePresets };
}

function isTrustPresetResolution(value: unknown): value is TrustPresetResolution {
  if (!value || typeof value !== "object") return false;
  const kind = (value as { kind?: unknown }).kind;
  return kind === "standard" || kind === "low_trust_review" || kind === "denied";
}

function parsePreset(
  value: unknown,
  source: TrustPresetPolicySource,
  sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>>,
): TrustPresetResolution | TrustPreset | null {
  if (value === undefined || value === null) return null;
  const parsed = trustPresetSchema.safeParse(value);
  if (!parsed.success) {
    return deny(
      "unsupported_trust_preset",
      source,
      `Unsupported trust preset in ${source} policy.`,
      sourcePresets,
    );
  }
  return parsed.data;
}

function parseReviewPresetId(
  value: unknown,
  source: TrustPresetPolicySource,
  sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>>,
): TrustPresetResolution | TrustPreset | null {
  if (value === undefined || value === null) return null;
  const parsed = lowTrustReviewPresetPolicySchema.safeParse(value);
  if (!parsed.success) {
    return deny(
      "unsupported_trust_preset",
      source,
      `Unsupported review preset in ${source} policy.`,
      sourcePresets,
    );
  }
  return parsed.data.id;
}

function parseAuthorizationPolicy(
  value: unknown,
  source: TrustPresetPolicySource,
  sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>>,
): TrustPresetResolution | JsonRecord | null {
  if (value === undefined || value === null) return null;
  const parsed = trustAuthorizationPolicySchema.safeParse(value);
  if (!parsed.success) {
    return deny(
      "invalid_authorization_policy",
      source,
      `Invalid authorization policy in ${source} policy.`,
      sourcePresets,
    );
  }
  return parsed.data as JsonRecord;
}

function parseBoundary(
  value: unknown,
  source: TrustPresetPolicySource,
  sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>>,
): TrustPresetResolution | LowTrustBoundary | null {
  if (value === undefined || value === null) return null;
  const parsed = lowTrustBoundarySchema.safeParse(value);
  if (!parsed.success) {
    return deny(
      "invalid_low_trust_boundary",
      source,
      `Invalid low-trust boundary in ${source} policy.`,
      sourcePresets,
    );
  }
  return parsed.data;
}

function parseSource(
  source: TrustPresetPolicySource,
  companyId: string | null | undefined,
  rawPolicy: JsonRecord | null,
  authorizationPolicyInput: unknown,
  sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>>,
): ParsedPolicySource | TrustPresetResolution {
  const topPreset = parsePreset(rawPolicy?.trustPreset, source, sourcePresets);
  if (isTrustPresetResolution(topPreset)) return topPreset;

  const topReviewPreset = parseReviewPresetId(rawPolicy?.reviewPreset, source, sourcePresets);
  if (isTrustPresetResolution(topReviewPreset)) return topReviewPreset;

  const authorizationPolicy = parseAuthorizationPolicy(authorizationPolicyInput, source, sourcePresets);
  if (isTrustPresetResolution(authorizationPolicy)) return authorizationPolicy;

  const authPreset = parsePreset(authorizationPolicy?.trustPreset, source, sourcePresets);
  if (isTrustPresetResolution(authPreset)) return authPreset;

  const authReviewPreset = parseReviewPresetId(authorizationPolicy?.reviewPreset, source, sourcePresets);
  if (isTrustPresetResolution(authReviewPreset)) return authReviewPreset;

  const boundary = parseBoundary(authorizationPolicy?.trustBoundary, source, sourcePresets);
  if (isTrustPresetResolution(boundary)) return boundary;

  const trustPreset = topPreset ?? topReviewPreset ?? authPreset ?? authReviewPreset;
  if (trustPreset) sourcePresets[source] = trustPreset;

  return {
    source,
    companyId: companyId ?? null,
    rawPolicy,
    authorizationPolicy,
    trustPreset,
    boundary,
    impliesLowTrust: trustPreset === LOW_TRUST_REVIEW_PRESET || Boolean(boundary),
  };
}

function normalizeSet(values: readonly string[] | undefined): string[] | undefined {
  if (values === undefined) return undefined;
  return [...new Set(values)].sort();
}

function intersectSets(left: string[] | undefined, right: string[] | undefined): string[] | undefined {
  const normalizedRight = normalizeSet(right);
  if (normalizedRight === undefined) return left;
  const normalizedLeft = normalizeSet(left);
  if (normalizedLeft === undefined) return normalizedRight;
  const rightSet = new Set(normalizedRight);
  return normalizedLeft.filter((value) => rightSet.has(value));
}

/**
 * The secret-binding and tool-class lists of a low-trust boundary are default-deny: a boundary that omits one grants
 * nothing from it (run-preparation and the tool-class checks read it as []). (The agent list keeps its own rule.) Two
 * boundaries are therefore intersected on what each one EFFECTIVELY allows, never on the optional field: a list one
 * boundary names and the other omits comes out empty, not as the one that was named. The scope lists (projects, issues)
 * are different: omitting one leaves that dimension to the other boundary.
 */
function intersectEffective(left: string[] | undefined, right: string[] | undefined): string[] | undefined {
  if (left === undefined && right === undefined) return undefined;
  return intersectSets(left ?? [], right ?? []);
}

function mergeBoundary(
  current: (LowTrustBoundary & { companyId: string }) | null,
  next: LowTrustBoundary,
  companyId: string,
  source: TrustPresetPolicySource,
  sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>>,
): (LowTrustBoundary & { companyId: string }) | TrustPresetResolution {
  if (next.companyId && next.companyId !== companyId) {
    return deny(
      "cross_company_boundary",
      source,
      "Low-trust boundary refers to a different company.",
      sourcePresets,
    );
  }

  const base = current ?? { mode: LOW_TRUST_REVIEW_PRESET, companyId };
  if (base.rootIssueId && next.rootIssueId && base.rootIssueId !== next.rootIssueId) {
    return deny(
      "conflicting_low_trust_boundary",
      source,
      "Low-trust boundary root issue scopes do not overlap.",
      sourcePresets,
    );
  }

  return {
    ...base,
    projectIds: intersectSets(base.projectIds, next.projectIds),
    rootIssueId: base.rootIssueId ?? next.rootIssueId,
    issueIds: intersectSets(base.issueIds, next.issueIds),
    // The first boundary is adopted as it is; each further one narrows what the earlier ones allow.
    allowedAgentIds: intersectSets(base.allowedAgentIds, next.allowedAgentIds),
    allowedSecretBindingIds: current === null ? normalizeSet(next.allowedSecretBindingIds) : intersectEffective(base.allowedSecretBindingIds, next.allowedSecretBindingIds),
    allowedToolClasses: current === null ? normalizeSet(next.allowedToolClasses) : intersectEffective(base.allowedToolClasses, next.allowedToolClasses),
    outputPromotionTarget: next.outputPromotionTarget ?? base.outputPromotionTarget,
  };
}

/**
 * The boundary of a run that has belonged to two projects: what BOTH sides allow, never what either adds. Every list is
 * intersected with an omitted list as the empty one (no list inherits from the other side), so the result allows nothing
 * a side did not. Scope is the root issue's tree, the named issues and the named projects; two sides with the same root
 * keep it and intersect the rest, and sides whose scopes cannot be compared (different roots, or a root on one side only)
 * are refused, as conflicting boundaries are.
 */
function combineBoundariesStrictly(
  left: (LowTrustBoundary & { companyId: string }) | null,
  right: (LowTrustBoundary & { companyId: string }) | null,
  sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>>,
): (LowTrustBoundary & { companyId: string }) | TrustPresetResolution | null {
  if (!left || !right) return left ?? right;
  if (left.rootIssueId !== right.rootIssueId) {
    return deny("conflicting_low_trust_boundary", "admitted_project",
      "Low-trust boundary scopes of the projects the task has belonged to do not overlap.", sourcePresets);
  }
  const strict = (a: string[] | undefined, b: string[] | undefined) =>
    a === undefined && b === undefined ? undefined : intersectSets(a ?? [], b ?? []);
  return {
    ...left,
    projectIds: strict(left.projectIds, right.projectIds),
    issueIds: strict(left.issueIds, right.issueIds),
    allowedAgentIds: strict(left.allowedAgentIds, right.allowedAgentIds),
    allowedSecretBindingIds: strict(left.allowedSecretBindingIds, right.allowedSecretBindingIds),
    allowedToolClasses: strict(left.allowedToolClasses, right.allowedToolClasses),
    outputPromotionTarget: right.outputPromotionTarget ?? left.outputPromotionTarget,
  };
}

function hasBoundaryScope(boundary: LowTrustBoundary): boolean {
  return Boolean(boundary.rootIssueId)
    || Boolean(boundary.projectIds?.length)
    || Boolean(boundary.issueIds?.length);
}

export function resolveCoreTrustPreset(input: ResolveCoreTrustPresetInput): TrustPresetResolution {
  const sourcePresets: Partial<Record<TrustPresetPolicySource, TrustPreset>> = {};
  const sources: ParsedPolicySource[] = [];

  const agentPermissions = asRecord(input.agent?.permissions);
  const agent = parseSource("agent", input.agent?.companyId, agentPermissions, agentPermissions?.authorizationPolicy, sourcePresets);
  if ("kind" in agent) return agent;
  sources.push(agent);

  const projectPolicy = asRecord(input.project?.executionWorkspacePolicy);
  const project = parseSource("project", input.project?.companyId, projectPolicy, projectPolicy?.authorizationPolicy, sourcePresets);
  if ("kind" in project) return project;
  sources.push(project);

  const admittedPolicy = asRecord(input.admittedProject?.executionWorkspacePolicy);
  const admittedProject = parseSource("admitted_project", input.admittedProject?.companyId, admittedPolicy,
    admittedPolicy?.authorizationPolicy, sourcePresets);
  if ("kind" in admittedProject) return admittedProject;

  const workspaceSourcePolicy = asRecord(input.workspaceSourceProject?.executionWorkspacePolicy);
  const workspaceSource = parseSource("workspace_source_project", input.workspaceSourceProject?.companyId,
    workspaceSourcePolicy, workspaceSourcePolicy?.authorizationPolicy, sourcePresets);
  if ("kind" in workspaceSource) return workspaceSource;
  sources.push(workspaceSource);

  const issuePolicy = asRecord(input.issue?.executionPolicy);
  const issue = parseSource("issue", input.issue?.companyId, issuePolicy, issuePolicy?.authorizationPolicy, sourcePresets);
  if ("kind" in issue) return issue;
  sources.push(issue);

  const runPolicy = asRecord(input.run?.executionPolicy);
  const run = parseSource("run", input.run?.companyId, runPolicy, runPolicy?.authorizationPolicy, sourcePresets);
  if ("kind" in run) return run;
  sources.push(run);

  // The run's boundary is the AND of two sides: the project the task is in now (with its workspace source) and the project
  // it was admitted under. Each side resolves its own sources as a single boundary does; the sides never inherit from each other.
  const admittedSide = input.admittedProject ? [...sources.filter(source => source.source !== "project" && source.source !== "workspace_source_project"), admittedProject] : null;
  for (const source of [...sources, ...(admittedSide ?? [])]) {
    if (source.companyId && source.companyId !== input.companyId) {
      return deny(
        "cross_company_boundary",
        source.source,
        "Policy source belongs to a different company.",
        sourcePresets,
      );
    }
  }

  const effectivePreset = [...sources, ...(admittedSide ?? [])].some((source) => source.impliesLowTrust)
    ? LOW_TRUST_REVIEW_PRESET
    : DEFAULT_TRUST_PRESET;

  if (effectivePreset === DEFAULT_TRUST_PRESET) {
    return {
      kind: "standard",
      preset: DEFAULT_TRUST_PRESET,
      boundary: null,
      sourcePresets,
    };
  }

  const mergeSide = (side: ParsedPolicySource[]): (LowTrustBoundary & { companyId: string }) | null | TrustPresetResolution => {
    let merged: (LowTrustBoundary & { companyId: string }) | null = null;
    for (const source of side) {
      if (!source.boundary) continue;
      const next = mergeBoundary(merged, source.boundary, input.companyId, source.source, sourcePresets);
      if (isTrustPresetResolution(next)) return next;
      merged = next;
    }
    return merged;
  };
  let boundary: (LowTrustBoundary & { companyId: string }) | null;
  const live = mergeSide(sources);
  if (live && isTrustPresetResolution(live)) return live;
  if (admittedSide) {
    const admitted = mergeSide(admittedSide);
    if (admitted && isTrustPresetResolution(admitted)) return admitted;
    // A low-trust side with no boundary scope is an empty scope, as a single low-trust boundary without one is: the AND of
    // the two sides then allows nothing, and the other side's scope must not stand in for it.
    for (const [side, merged] of [[sources, live], [admittedSide, admitted]] as const) {
      if (side.some((source) => source.impliesLowTrust) && (!merged || !hasBoundaryScope(merged as LowTrustBoundary))) {
        return deny(
          "missing_low_trust_boundary_scope",
          null,
          MISSING_LOW_TRUST_BOUNDARY_SCOPE_DETAIL,
          sourcePresets,
        );
      }
    }
    const both = combineBoundariesStrictly(live as (LowTrustBoundary & { companyId: string }) | null,
      admitted as (LowTrustBoundary & { companyId: string }) | null, sourcePresets);
    if (both && isTrustPresetResolution(both)) return both;
    boundary = both as (LowTrustBoundary & { companyId: string }) | null;
  } else boundary = live as (LowTrustBoundary & { companyId: string }) | null;

  if (!boundary || !hasBoundaryScope(boundary)) {
    return deny(
      "missing_low_trust_boundary_scope",
      null,
      MISSING_LOW_TRUST_BOUNDARY_SCOPE_DETAIL,
      sourcePresets,
    );
  }

  return {
    kind: "low_trust_review",
    preset: LOW_TRUST_REVIEW_PRESET,
    boundary,
    sourcePresets,
  };
}

function storedPermissionsImplyLowTrust(permissions: unknown): boolean {
  const record = asRecord(permissions);
  if (!record) return false;
  const authorizationPolicy = asRecord(record.authorizationPolicy);
  return (
    record.trustPreset === LOW_TRUST_REVIEW_PRESET ||
    authorizationPolicy?.trustPreset === LOW_TRUST_REVIEW_PRESET ||
    asRecord(record.reviewPreset)?.id === LOW_TRUST_REVIEW_PRESET ||
    asRecord(authorizationPolicy?.reviewPreset)?.id === LOW_TRUST_REVIEW_PRESET ||
    asRecord(authorizationPolicy?.trustBoundary) !== null
  );
}

/**
 * The one low-trust classification for stored agent permissions: either the
 * resolver the product's native trust code uses resolves away from "standard"
 * (a malformed or incomplete low-trust policy resolves to "denied" and stays
 * fail-closed), or any stored low-trust marker says low trust. A top-level
 * standard preset must never mask a nested low-trust policy.
 */
export function agentPermissionsAreLowTrust(companyId: string | null | undefined, permissions: unknown): boolean {
  if (storedPermissionsImplyLowTrust(permissions)) return true;
  return resolveCoreTrustPreset({
    companyId: companyId ?? "",
    agent: { companyId: companyId ?? null, permissions },
  }).kind !== "standard";
}

/** An exact issue grant does not grant its project's files. A root grant does. */
export function isProjectWithinLowTrustBoundary(
  boundary: LowTrustBoundary & { companyId: string },
  projectId: string,
  root?: { id: string; companyId: string; projectId?: string | null } | null,
): boolean {
  return boundary.projectIds?.includes(projectId) === true || Boolean(root && root.id === boundary.rootIssueId &&
    root.companyId === boundary.companyId && root.projectId === projectId);
}

export function isIssueWithinLowTrustBoundary(
  boundary: LowTrustBoundary & { companyId: string },
  issue: { companyId: string; id?: string | null; projectId?: string | null },
): boolean {
  if (issue.companyId !== boundary.companyId) return false;
  if (issue.id && issue.id === boundary.rootIssueId) return true;
  if (issue.id && boundary.issueIds?.includes(issue.id)) return true;
  if (issue.projectId && boundary.projectIds?.includes(issue.projectId)) return true;
  return false;
}
