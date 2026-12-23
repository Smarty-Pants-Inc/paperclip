import type { AgentAppearance } from "../agent-appearance.js";
import type {
  AgentSecretBindingPolicyMode,
  SecretAccessOutcome,
  SecretBindingTargetType,
  SecretManagedMode,
  SecretProvider,
  SecretProviderConfigHealthStatus,
  SecretProviderConfigStatus,
  SecretProjectionClass,
  SecretScope,
  SecretStatus,
  SecretVersionStatus,
} from "../constants.js";

export type {
  SecretAccessOutcome,
  SecretBindingTargetType,
  SecretManagedMode,
  SecretProvider,
  SecretProviderConfigHealthStatus,
  SecretProviderConfigStatus,
  SecretProjectionClass,
  SecretScope,
  SecretStatus,
  SecretVersionStatus,
};

export type SecretVersionSelector = number | "latest";

export interface EnvPlainBinding {
  type: "plain";
  value: string;
}

export interface EnvSecretRefBinding {
  type: "secret_ref";
  secretId: string;
  version?: SecretVersionSelector;
  projectionClass?: SecretProjectionClass;
  projectionAllowlistKey?: string | null;
}

export interface EnvUserSecretRefBinding {
  type: "user_secret_ref";
  key: string;
  version?: SecretVersionSelector;
  required?: boolean;
  allowMissingOverride?: boolean;
}

// Backward-compatible: legacy plaintext string values are still accepted.
export type EnvBinding = string | EnvPlainBinding | EnvSecretRefBinding | EnvUserSecretRefBinding;

export type AgentEnvConfig = Record<string, EnvBinding>;

export interface CompanySecret {
  id: string;
  companyId: string;
  scope: SecretScope;
  ownerUserId: string | null;
  userSecretDefinitionId: string | null;
  key: string;
  name: string;
  provider: SecretProvider;
  status: SecretStatus;
  managedMode: SecretManagedMode;
  externalRef: string | null;
  providerConfigId: string | null;
  providerMetadata: Record<string, unknown> | null;
  latestVersion: number;
  description: string | null;
  lastResolvedAt: Date | null;
  lastRotatedAt: Date | null;
  deletedAt: Date | null;
  createdByAgentId: string | null;
  createdByUserId: string | null;
  referenceCount?: number;
  createdAt: Date;
  updatedAt: Date;
}

export interface UserSecretDefinition {
  id: string;
  companyId: string;
  key: string;
  name: string;
  description: string | null;
  status: SecretStatus;
  provider: SecretProvider;
  managedMode: SecretManagedMode;
  providerConfigId: string | null;
  providerMetadata: Record<string, unknown> | null;
  usageGuidance: string | null;
  createdByAgentId: string | null;
  createdByUserId: string | null;
  updatedByAgentId: string | null;
  updatedByUserId: string | null;
  deletedAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface UserSecretDeclaration {
  id: string;
  companyId: string;
  userSecretDefinitionId: string;
  targetType: SecretBindingTargetType;
  targetId: string;
  configPath: string;
  envKey: string;
  versionSelector: SecretVersionSelector;
  required: boolean;
  allowMissingOverride: boolean;
  label: string | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface UserSecretCoverageSummary {
  definitionId: string;
  configuredCount: number;
  missingCount: number;
  inactiveCount: number;
}

export interface SecretProviderDescriptor {
  id: SecretProvider;
  label: string;
  requiresExternalRef: boolean;
  supportsManagedValues?: boolean;
  supportsExternalReferences?: boolean;
  supportsExternalValueWrites?: boolean;
  /** Whether the provider lists a vault's entries for import. Read this rather than testing for one provider. */
  listsRemoteSecrets?: boolean;
  configured?: boolean;
}

export interface LocalEncryptedProviderConfig {
  backupReminderAcknowledged?: boolean;
}

export interface AwsSecretsManagerProviderConfig {
  region: string;
  namespace?: string | null;
  secretNamePrefix?: string | null;
  kmsKeyId?: string | null;
  ownerTag?: string | null;
  environmentTag?: string | null;
}

export interface GcpSecretManagerProviderConfig {
  projectId?: string | null;
  location?: string | null;
  namespace?: string | null;
  secretNamePrefix?: string | null;
}

export interface VaultProviderConfig {
  address?: string | null;
  namespace?: string | null;
  mountPath?: string | null;
  secretPathPrefix?: string | null;
}

/** A 1Password provider vault: the 26-character id of the one vault this company is mapped to on the server. */
export interface OnePasswordProviderConfig {
  vaultId: string;
}

export type SecretProviderConfigPayload =
  | LocalEncryptedProviderConfig
  | AwsSecretsManagerProviderConfig
  | GcpSecretManagerProviderConfig
  | VaultProviderConfig
  | OnePasswordProviderConfig;

export interface SecretProviderConfigHealthDetails {
  code: string;
  message: string;
  missingFields?: string[];
  guidance?: string[];
  /** A 1Password provider vault's health. It holds no value and no token, only facts about them. */
  onePassword?: OnePasswordProviderHealthFacts;
}

export interface OnePasswordProviderHealthFacts {
  tokenPresent: boolean;
  allowedVaultsParse: boolean;
  deniedItemsPresent: boolean;
  deniedItemCount: number;
  /** Whether this company is mapped to this provider vault's vault on the server. */
  vaultMapped: boolean;
  /** Whether the mapped vault is visible to the provider's token (one read). */
  vaultVisible: boolean;
  /** For each 1Password connection of the company: whether its credential is the provider's token, compared by SHA-256. Null when it could not be read. */
  connections: Array<{ connectionId: string; name: string; credentialIsProviderToken: boolean | null }>;
  /** This company's 1Password resolutions in the last 24 hours, counted by outcome code. */
  accessCodeCounts: Record<string, number>;
}

export interface CompanySecretProviderConfig {
  id: string;
  companyId: string;
  provider: SecretProvider;
  displayName: string;
  status: SecretProviderConfigStatus;
  isDefault: boolean;
  config: SecretProviderConfigPayload;
  healthStatus: SecretProviderConfigHealthStatus | null;
  healthCheckedAt: Date | null;
  healthMessage: string | null;
  healthDetails: SecretProviderConfigHealthDetails | null;
  disabledAt: Date | null;
  createdByAgentId: string | null;
  createdByUserId: string | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface SecretProviderConfigHealthResponse {
  configId: string;
  provider: SecretProvider;
  status: SecretProviderConfigHealthStatus;
  message: string;
  details: SecretProviderConfigHealthDetails;
  checkedAt: Date;
}

export interface SecretProviderConfigDiscoverySignal {
  namespace: string | null;
  secretNamePrefix: string | null;
  environmentTag: string | null;
  ownerTag: string | null;
  kmsKeyId: string | null;
  hasKmsKey: boolean;
  sampleCount: number;
  paperclipManagedSampleCount: number;
  skippedForeignPaperclipSampleCount: number;
}

export interface SecretProviderConfigDiscoverySample {
  name: string;
  hasKmsKey: boolean;
  tagKeys: string[];
}

export interface SecretProviderConfigDiscoveryCandidate {
  provider: SecretProvider;
  displayName: string;
  config: SecretProviderConfigPayload;
  sampleCount: number;
  samples: SecretProviderConfigDiscoverySample[];
  signals: SecretProviderConfigDiscoverySignal;
  warnings: string[];
}

export interface SecretProviderConfigDiscoveryPreviewResult {
  provider: SecretProvider;
  nextToken: string | null;
  sampledSecretCount: number;
  skippedForeignPaperclipSampleCount: number;
  candidates: SecretProviderConfigDiscoveryCandidate[];
  warnings: string[];
}

export interface CompanySecretVersion {
  id: string;
  secretId: string;
  version: number;
  providerVersionRef: string | null;
  status: SecretVersionStatus;
  fingerprintSha256: string;
  rotationJobId: string | null;
  createdAt: Date;
  revokedAt: Date | null;
}

export interface CompanySecretBinding {
  id: string;
  companyId: string;
  secretId: string;
  targetType: SecretBindingTargetType;
  targetId: string;
  configPath: string;
  versionSelector: SecretVersionSelector;
  required: boolean;
  label: string | null;
  projectionClass: SecretProjectionClass;
  projectionAllowlistKey: string | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface CompanySecretBindingTarget {
  type: SecretBindingTargetType;
  id: string;
  label: string;
  href: string | null;
  status: string | null;
}

export interface CompanySecretUsageBinding extends CompanySecretBinding {
  target: CompanySecretBindingTarget;
}

export interface SecretAccessEvent {
  id: string;
  companyId: string;
  secretId: string | null;
  userSecretDefinitionId: string | null;
  secretScope: SecretScope;
  version: number | null;
  provider: SecretProvider;
  responsibleUserId: string | null;
  credentialOwnerUserId: string | null;
  credentialSubjectType: string | null;
  credentialSubjectId: string | null;
  actorType: "agent" | "user" | "system" | "plugin";
  actorId: string | null;
  consumerType: SecretBindingTargetType | "agent_api" | "plugin_worker";
  consumerId: string;
  configPath: string | null;
  issueId: string | null;
  heartbeatRunId: string | null;
  pluginId: string | null;
  outcome: SecretAccessOutcome;
  errorCode: string | null;
  createdAt: Date;
}

export type RemoteSecretImportCandidateStatus = "ready" | "duplicate" | "conflict";

export interface RemoteSecretImportConflict {
  type: "exact_reference" | "name" | "key" | "provider_guardrail";
  message: string;
  existingSecretId?: string;
}

export interface RemoteSecretImportCandidate {
  externalRef: string;
  remoteName: string;
  name: string;
  key: string;
  providerVersionRef: string | null;
  providerMetadata: Record<string, unknown> | null;
  status: RemoteSecretImportCandidateStatus;
  importable: boolean;
  conflicts: RemoteSecretImportConflict[];
}

export interface RemoteSecretImportPreviewResult {
  providerConfigId: string;
  provider: SecretProvider;
  nextToken: string | null;
  candidates: RemoteSecretImportCandidate[];
}

export type RemoteSecretImportRowStatus = "imported" | "skipped" | "error";

export interface RemoteSecretImportRowResult {
  externalRef: string;
  name: string;
  key: string;
  status: RemoteSecretImportRowStatus;
  reason: string | null;
  secretId: string | null;
  conflicts: RemoteSecretImportConflict[];
}

export interface RemoteSecretImportResult {
  providerConfigId: string;
  provider: SecretProvider;
  importedCount: number;
  skippedCount: number;
  errorCount: number;
  results: RemoteSecretImportRowResult[];
}

/* -------------------------------------------------------------------------- */
/* Proposed secrets & bindings (PAP-14731)                                    */
/* -------------------------------------------------------------------------- */

export type SecretProposalKind = "secret" | "binding";
export type SecretProposalStatus =
  | "pending"
  | "approved"
  | "rejected"
  | "withdrawn"
  | "expired";

/** Minimal agent reference surfaced on a proposal (proposer / binding target). */
export interface SecretProposalAgentRef {
  appearance?: AgentAppearance | null;
  avatarUrl?: string;
  id: string;
  name: string;
  /** lucide icon slug, if the agent has one. */
  icon: string | null;
}

/** Provenance link to the issue a proposal originated from. */
export interface SecretProposalIssueRef {
  id: string;
  /** Human key, e.g. `PAP-14743`. */
  key: string;
  title: string;
}

/**
 * Board-facing view of a secret/binding proposal. The proposed value is NEVER
 * included — secret-kind proposals expose only `valueFingerprintSha256` and
 * `valueLength`, mirroring the no-human-value-read posture (plan §Security 4).
 */
export interface SecretProposalView {
  id: string;
  companyId: string;
  kind: SecretProposalKind;
  status: SecretProposalStatus;
  justification: string;

  // --- secret-kind ---
  proposedName: string | null;
  proposedKey: string | null;
  proposedDescription: string | null;
  valueFingerprintSha256: string | null;
  valueLength: number | null;

  // --- binding-kind ---
  /** Set when the binding references an existing live secret. */
  secretId: string | null;
  /** Resolved name of the live secret referenced by `secretId`, for display. */
  secretName: string | null;
  /** Set when the binding depends on a still-pending secret proposal (cascade pairing). */
  secretProposalId: string | null;
  /** Resolved proposed name of the dependency secret proposal, for display. */
  secretProposalName: string | null;
  /** Binding target type (`"agent"` in v1). */
  targetType: SecretBindingTargetType | null;
  /** Resolved target agent for the binding. */
  target: SecretProposalAgentRef | null;
  /** Delivery path: `env.<KEY>` (env var) or `access.<ALIAS>` (agent API). */
  configPath: string | null;

  // --- provenance ---
  proposedBy: SecretProposalAgentRef;
  originIssue: SecretProposalIssueRef | null;
  originRunId: string;
  /** ISO timestamp; pending proposals auto-expire (default 14d). */
  expiresAt: string;
  createdAt: string;

  // --- resolution (terminal statuses only) ---
  resolvedByUserId: string | null;
  /**
   * The company policy that approved the proposal, when no person did:
   * `automatic` means the agent secret binding policy applied the binding,
   * in the proposing request or once its target's conversations ended. Null
   * when a person decided or it is still pending. Optional, like `waitsFor`, so a
   * view without it reads as no policy decision.
   */
  resolvedByPolicy?: AgentSecretBindingPolicyMode | null;
  /**
   * `target_conversations` while the company policy holds a pending binding
   * until its target has no kept conversation left; it then applies by itself
   * (no person decides, and nothing starts over). Null otherwise.
   */
  waitsFor?: "target_conversations" | null;
  /**
   * `target_conversations` on a person's card for a binding that waited for its
   * target before the policy stopped applying it: a person's approval succeeds
   * only once the target holds no kept conversation or unfinished run (409
   * before then), so none of them starts over. Null otherwise.
   */
  approvalWaitsFor?: "target_conversations" | null;
  /** Plain words for `waitsFor`, returned to the proposer and readable by the target. */
  waitingNote?: string | null;
  resolvedAt: string | null;
  resolutionReason: string | null;
  createdSecretId: string | null;
  appliedBindingConfigPath: string | null;

  /**
   * Server-computed permission preflight for the current viewer, mirroring the
   * exact authz the approve path enforces. Secret-kind approval uses the same
   * company-secret write boundary as the normal company-secret create route;
   * binding-kind approval additionally requires `agent_config:update` on the
   * target agent. Approve is disabled with `approveBlockReason` shown when this
   * is `false`.
   */
  viewerCanApprove: boolean;
  approveBlockReason: string | null;
}

/** Approve body: cascade a proposed dependency secret and/or re-folder/rename before landing. */
/**
 * `GET`/`PUT /api/companies/:companyId/agent-secret-binding-policy`, for company
 * admins only. `personApprovalSecrets` are the live company secrets an admin
 * marked as holding a client's or another party's data.
 */
export interface AgentSecretBindingPolicyView {
  companyId: string;
  mode: AgentSecretBindingPolicyMode;
  personApprovalSecrets: Array<{ id: string; name: string; key: string }>;
  /**
   * Live company secrets that no company admin has sorted yet. Every company
   * secret starts so, unless the admin who makes it sorts it in the same
   * request. A binding of one waits for a person until an admin sorts it
   * once, as fine for agents or as client data.
   */
  unsortedSecrets: Array<{ id: string; name: string; key: string }>;
  /**
   * Names this mode, set of marks and list of secrets not yet sorted. A change
   * sends it back as `expectedRevision`; if another admin changed the policy
   * meanwhile, the change is refused with 409 instead of undoing theirs.
   */
  revision: string;
}

export interface ApproveSecretProposalInput {
  /** Approve a pending dependency secret proposal in the same transaction. */
  cascade?: boolean;
  /** Re-folder / rename / re-provider a secret-kind proposal before it lands. */
  overrides?: {
    name?: string;
    description?: string | null;
    providerConfigId?: string | null;
  };
}

export interface RejectSecretProposalInput {
  reason: string;
}
