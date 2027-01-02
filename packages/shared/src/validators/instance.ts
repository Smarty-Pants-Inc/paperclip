import { z } from "zod";
import { DEFAULT_FEEDBACK_DATA_SHARING_PREFERENCE } from "../types/feedback.js";
import {
  DAILY_RETENTION_PRESETS,
  WEEKLY_RETENTION_PRESETS,
  MONTHLY_RETENTION_PRESETS,
  DEFAULT_BACKUP_RETENTION,
} from "../types/instance.js";
import { feedbackDataSharingPreferenceSchema } from "./feedback.js";
import { shapeWithoutDefaults } from "./partial.js";

function presetSchema<T extends readonly number[]>(presets: T, label: string) {
  return z.number().refine(
    (v): v is T[number] => (presets as readonly number[]).includes(v),
    { message: `${label} must be one of: ${presets.join(", ")}` },
  );
}

export const backupRetentionPolicySchema = z.object({
  dailyDays: presetSchema(DAILY_RETENTION_PRESETS, "dailyDays").default(DEFAULT_BACKUP_RETENTION.dailyDays),
  weeklyWeeks: presetSchema(WEEKLY_RETENTION_PRESETS, "weeklyWeeks").default(DEFAULT_BACKUP_RETENTION.weeklyWeeks),
  monthlyMonths: presetSchema(MONTHLY_RETENTION_PRESETS, "monthlyMonths").default(DEFAULT_BACKUP_RETENTION.monthlyMonths),
});

const routeModelSchema = z.string().max(200).regex(/^[^/\s]+\/\S+$/, "Name the route and the model: route/model");
const modelAfterRefusalEntrySchema = z.object({
  from: routeModelSchema,
  to: routeModelSchema,
  effort: z.enum(["off", "minimal", "low", "medium", "high", "xhigh", "max"]).optional(),
  connectionId: z.string().uuid().optional(),
  review: z.literal(true).optional(),
  contextWindow: z.number().int().min(1_000).max(10_000_000).optional(),
  perDay: z.number().int().min(1).max(1_000).optional(),
}).strict().refine(entry => entry.connectionId === undefined || entry.contextWindow !== undefined, "Name the contextWindow of the model on another connection");

const modelAfterRefusalModelsSchema = z.array(modelAfterRefusalEntrySchema).max(50);
const modelAfterRefusalListSchema = z.union([modelAfterRefusalModelsSchema, z.object({
  models: modelAfterRefusalModelsSchema,
  reviewers: z.object({
    agents: z.array(z.string().uuid()).max(200).optional(),
    taskLabel: z.object({ key: z.string().min(1).max(200), value: z.string().min(1).max(200) }).strict().optional(),
  }).strict().optional(),
}).strict()]);

/** The saved lists, read one by one: a damaged entry is dropped alone, and never costs another entry, company or setting. Where what
 * counts as a review cannot be read, the company's whole list is dropped: without it a review could follow the entries of other work. */
export function readSavedModelAfterRefusal(raw: unknown): Record<string, z.infer<typeof modelAfterRefusalListSchema>> {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return {};
  return Object.fromEntries(Object.entries(raw).flatMap(([companyId, saved]) => {
    if (!z.string().uuid().safeParse(companyId).success || !saved || typeof saved !== "object") return [];
    const models = (Array.isArray(saved) ? saved : Array.isArray((saved as { models?: unknown }).models) ? (saved as { models: unknown[] }).models : [])
      .flatMap(entry => modelAfterRefusalEntrySchema.safeParse(entry).data ?? []).slice(0, 50);
    const list = modelAfterRefusalListSchema.safeParse(Array.isArray(saved) ? models : { ...saved, models });
    return list.success ? [[companyId, list.data]] : [];
  }));
}
const modelSlotCount = z.number().int().nonnegative();
export const patchRunSlotsByModelSchema = z.object({
  claude: modelSlotCount.nullable().optional(),
  claudeHelpers: modelSlotCount.nullable().optional(),
  gpt: modelSlotCount.nullable().optional(),
  gptHelpers: modelSlotCount.nullable().optional(),
}).strict();

export const instanceGeneralSettingsSchema = z.object({
  censorUsernameInLogs: z.boolean().default(false),
  feedbackDataSharingPreference: feedbackDataSharingPreferenceSchema.default(
    DEFAULT_FEEDBACK_DATA_SHARING_PREFERENCE,
  ),
  backupRetention: backupRetentionPolicySchema.default(DEFAULT_BACKUP_RETENTION),
  // Execution policy. Absent/"any" = unrestricted; "kubernetes" forces the
  // Kubernetes sandbox provider and denies local/ssh execution (cloud_tenant).
  executionMode: z.enum(["kubernetes", "any"]).optional(),
  // Fork: "Show reasoning" for a person who has not chosen. Absent = Inline.
  reasoningDisplayDefault: z.enum(["inline", "folded"]).optional(),
  // Null is a patch instruction to remove a key, never a stored limit. This reads what is stored: a limit that
  // only a newer version knows is skipped, and a damaged one drops the limits, never the other settings.
  runSlotsByModel: z.object({
    claude: modelSlotCount.optional(),
    claudeHelpers: modelSlotCount.optional(),
    gpt: modelSlotCount.optional(),
    gptHelpers: modelSlotCount.optional(),
  }).optional().catch(undefined),
  // Kill switch for links between a person's primary agents in two companies. On: every link on this server
  // stops at once, in both directions, and nothing is written onto any link, so turning it off restores them.
  // Absent means off.
  primaryAgentLinksStopped: z.boolean().optional(),
  // A theme the served page offers (its paperclip-ui-themes meta tag); null is the build's own look.
  uiTheme: z.string().regex(/^[a-z0-9][a-z0-9-]{0,31}$/).nullable().default(null),
  productName: z.string().trim().min(1).max(40).regex(/^[^\p{Cc}\p{Cs}]*$/u).nullable().default(null),
  // Fork: per company, the model and effort a task goes on with after a refused turn. Absent or empty = none.
  modelAfterRefusal: z.record(z.string().uuid(), modelAfterRefusalListSchema).optional(),
}).strict();

export const patchInstanceGeneralSettingsSchema = z
  .object(shapeWithoutDefaults(instanceGeneralSettingsSchema.shape))
  .partial()
  .extend({ runSlotsByModel: patchRunSlotsByModelSchema.optional() })
  .strict();

export const instanceExperimentalSettingsSchema = z.object({
  enableEnvironments: z.boolean().default(false),
  enableNativeRunner: z.boolean().default(true),
  enableAiConnectionRouters: z.boolean().default(false),
  enableManagedSandboxOnly: z.boolean().default(false),
  enableIsolatedWorkspaces: z.boolean().default(false),
  remoteWorkspaceStorageEnabled: z.boolean().default(true),
  enableStalledRunStop: z.boolean().default(false),
  enableIsolatedWorkspacesByDefault: z.boolean().default(false),
  enableStreamlinedLeftNavigation: z.boolean().default(true),
  enableStreamlinedUi: z.boolean().default(true),
  // Deprecated compatibility key. Apps is a standard product surface and is
  // always enabled; this remains accepted so older stored rows and managed
  // configs continue to load during upgrades.
  enableApps: z.boolean().default(true),
  // Deprecated compatibility key. Assistant connections (MCP) graduated from
  // Experimental and are always enabled; older stored rows, managed configs
  // and clients may still send it.
  enablePublicMcp: z.boolean().default(true),
  enableOpenAiDot: z.boolean().default(false),
  enableGrokBot: z.boolean().default(false),
  enableMuse: z.boolean().default(false),
  enableOwnComputer: z.boolean().default(false),
  enableChatConnectors: z.boolean().default(false),
  // Deprecated compatibility key. GitHub review bots graduated from
  // Experimental and are always enabled; older stored rows, managed configs
  // and clients may still send it.
  enableGitHubReviewBots: z.boolean().default(true),
  // Compatibility only: old stored and managed values must still parse.
  enableMcpAggregators: z.boolean().default(true),
  enableMemoryConnectors: z.boolean().default(false),
  enablePaperclipNotebook: z.boolean().default(false),
  enableGoogleWorkspaceConnector: z.boolean().default(false),
  enableDreamdataConnector: z.boolean().default(false),
  enableGoogleWorkspaceSelfManagedConnector: z.boolean().default(true),
  enableAwsConnector: z.boolean().default(true),
  enableAzureFoundry: z.boolean().default(false),
  enableAgentChat: z.boolean().default(true),
  enableCombinedInboxTasks: z.boolean().default(false),
  enableArtifactsV1: z.boolean().default(true),
  enableConferenceRoomChat: z.boolean().default(false),
  enableClassicTaskInterface: z.boolean().default(false),
  enableLegacyComposerSubmit: z.boolean().default(false),
  enableIssuePlanDecompositions: z.boolean().default(false),
  enableExperimentalFileViewer: z.boolean().default(false),
  enableExternalObjects: z.boolean().default(false),
  enableSmokeLab: z.boolean().default(false),
  enableBuiltInAgents: z.boolean().default(false),
  enableBetaSkills: z.boolean().default(false),
  enableSummaries: z.boolean().default(false),
  enableStatusCards: z.boolean().default(false),
  enableResponsibilities: z.boolean().default(false),
  enableRecords: z.boolean().default(false),
  enableSmarts: z.boolean().default(false),
  enableDecisions: z.boolean().default(false),
  enableFastResponses: z.boolean().default(false),
  enableDecisionPrioritization: z.boolean().default(false),
  enableGoalsSidebarLink: z.boolean().default(false),
  enableServerInfoDebugView: z.boolean().default(false),
  enablePaperclipDeveloperMode: z.boolean().default(false),
  enableSimplifiedEnglishInteractions: z.boolean().default(false),
  enableFirstTaskPlanProposal: z.boolean().default(false),
  enableCloudTrialInference: z.boolean().default(false),
  enableQueuedMessageSteerCountdown: z.boolean().default(false),
  autoRestartDevServerWhenIdle: z.boolean().default(false),
  enableWorkspaceBranchReconcileForward: z.boolean().default(true),
  enableWorkspaceDirtyQuarantineRepair: z.boolean().default(true),
  enableOwnerInstanceAdmin: z.boolean().default(false),
  // Kill switch for the sandbox duplex command-stream bridge. Default off. When
  // off the host keeps the file bridge for every run with no manifest change and
  // no redeploy. The host reads this per run before it selects the transport.
  enableSandboxDuplexBridge: z.boolean().default(false),
  // Guard for links between a person's primary agents in two companies. Off until an instance admin turns it on;
  // from then on a signed-in person links their own accounts without an admin. Off (or the kill switch) pauses every link.
  enablePrimaryAgentLinks: z.boolean().default(false),
  // MCP Tasks (io.modelcontextprotocol/tasks): durable long provider calls.
  // Off: Paperclip never declares the extension, so servers never return tasks.
  enableMcpTasks: z.boolean().default(false),
  // Trusted /swarm for Google Antigravity agents (Antigravity CLI route). Default off.
  enableAntigravitySwarm: z.boolean().default(false),
  // A personal assistant connection may read its own person's question cards. Default off.
  enableAssistantQuestionCards: z.boolean().default(false),
  // Deprecated compatibility key. Runner ingress follows enableNativeRunner;
  // this remains accepted so older stored rows and managed configs keep loading.
  enableRunnerPreviewIngress: z.boolean().default(false),
  enableWorktreeRunExecution: z.boolean().default(false),
  enableInteractiveDecisionViews: z.boolean().default(false),
  enableCodeMode: z.boolean().default(false),
  // Not a flag: the agents that are principals' agents, set by the instance operator (no product UI).
  // Unset (absent or null) keeps every member's main agent in the sidebar list.
  principalAgentIds: z.array(z.string().uuid()).max(100).nullable().optional(),
  worktreeRunExecutionActivatedAt: z.string().datetime().nullable().default(null),
  worktreeRunExecutionActivationInstanceId: z.string().min(1).nullable().default(null),
}).strict();

export const patchInstanceExperimentalSettingsSchema = z
  .object(
    shapeWithoutDefaults(
      instanceExperimentalSettingsSchema
        .omit({
          worktreeRunExecutionActivatedAt: true,
          worktreeRunExecutionActivationInstanceId: true,
        })
        .shape,
    ),
  )
  .partial()
  .strip();

export const managedSettingMetadataSchema = z.object({
  managed: z.literal(true),
  managedBy: z.literal("paperclip-cloud"),
}).strict();

// Response shape of the experimental settings endpoints: on cloud-managed
// instances every overlaid key is listed in `managedKeys`; self-hosted
// responses omit the field entirely.
export const instanceExperimentalSettingsWithManagedSchema = instanceExperimentalSettingsSchema.extend({
  managedKeys: z.record(z.string(), managedSettingMetadataSchema).optional(),
}).strict();

export const patchInstanceSettingsSchema = z.object({
  defaultEnvironmentId: z.string().guid().nullable().optional(),
}).strict();

// The longest time a task drain can run before it expires on its own. A
// caller can send a shorter `ttlMs`, but not a longer one — the request must
// fail instead of the server silently clamping the value.
export const MAX_TASK_DRAIN_TTL_MS = 24 * 60 * 60 * 1000;

export const startTaskDrainRequestSchema = z.object({
  purpose: z.literal("idle").optional(),
  ttlMs: z.number().int().positive().max(MAX_TASK_DRAIN_TTL_MS).nullable().optional(),
}).strict().refine(value => value.purpose !== "idle" ||
  (typeof value.ttlMs === "number" && value.ttlMs >= 5_000 && value.ttlMs <= 300_000),
  { message: "Idle holds require ttlMs between 5000 and 300000", path: ["ttlMs"] });

export type InstanceGeneralSettings = z.infer<typeof instanceGeneralSettingsSchema>;
// The patch schema removes each default so an absent key stays absent. Declare
// the type from the full settings type, so every field keeps its precise type.
export type PatchInstanceGeneralSettings = Partial<Omit<InstanceGeneralSettings, "runSlotsByModel">> & {
  runSlotsByModel?: z.infer<typeof patchRunSlotsByModelSchema>;
};
export type InstanceExperimentalSettings = z.infer<typeof instanceExperimentalSettingsSchema>;
export type PatchInstanceExperimentalSettings = Partial<
  Omit<
    InstanceExperimentalSettings,
    "worktreeRunExecutionActivatedAt" | "worktreeRunExecutionActivationInstanceId"
  >
>;
export type PatchInstanceSettings = z.infer<typeof patchInstanceSettingsSchema>;
export type StartTaskDrainRequest = z.infer<typeof startTaskDrainRequestSchema>;

export const instanceSettingsSchema = z.object({
  id: z.string().guid(),
  defaultEnvironmentId: z.string().guid().nullable(),
  general: instanceGeneralSettingsSchema,
  experimental: instanceExperimentalSettingsWithManagedSchema,
  createdAt: z.union([z.date(), z.string().datetime()]),
  updatedAt: z.union([z.date(), z.string().datetime()]),
}).strict();
