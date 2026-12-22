import { describe, expect, it } from "vitest";
import { normalizeExperimentalSettings } from "../services/instance-settings.js";

// Fork-only cases moved out of instance-settings-service.test.ts, which stays byte-equal to upstream
// paperclipai/paperclip. Setup and helpers are copied from that file.

describe("instance settings service", () => {
  it("ignores retired experimental flags without resetting current settings", () => {
    expect(normalizeExperimentalSettings({
      enableEnvironments: true,
      enableNativeRunner: false,
      enableAiConnectionRouters: false,
      enableManagedSandboxOnly: false,
      enableIsolatedWorkspaces: true,
      enableIssuePlanDecompositions: true,
      enableExperimentalFileViewer: true,
      enableBuiltInAgents: true,
      enableGoalsSidebarLink: true,
      enableServerInfoDebugView: true,
      enablePaperclipDeveloperMode: true,
      autoRestartDevServerWhenIdle: true,
      enableWorkspaceBranchReconcileForward: true,
      enableWorkspaceDirtyQuarantineRepair: false,
      enableNewestFirstIssueThread: true,
      enablePipelines: true,
      enableCases: true,
    })).toEqual({
      enableEnvironments: true,
      enableNativeRunner: false,
      remoteWorkspaceStorageEnabled: true,
      enableAiConnectionRouters: false,
      enableManagedSandboxOnly: false,
      enableIsolatedWorkspaces: true,
      enableIsolatedWorkspacesByDefault: false,
      enableStreamlinedLeftNavigation: true,
      enableStreamlinedUi: true,
      enableApps: true,
    enableMcpAggregators: true,
      enableAgentChat: true,
      enablePublicMcp: true,
      enableOpenAiDot: false,
      enableMuse: false,
      enableGrokBot: false,
      enableCombinedInboxTasks: false,
      enableArtifactsV1: true,
      enableChatConnectors: false,
      enableGitHubReviewBots: true,
      enableMemoryConnectors: false,
      enablePaperclipNotebook: false,
      enableGoogleWorkspaceConnector: false,
      enableGoogleWorkspaceSelfManagedConnector: true,
      enableAwsConnector: true,
      enableConferenceRoomChat: false,
      enableClassicTaskInterface: false,
      enableLegacyComposerSubmit: false,
      enableExternalObjects: false,
      enableSmokeLab: false,
      enableCloudTrialInference: false,
      enableIssuePlanDecompositions: true,
      enableExperimentalFileViewer: true,
      enableBuiltInAgents: true,
      enableBetaSkills: false,
      enableSummaries: false,
      enableStatusCards: false,
      enableResponsibilities: false,
      enableRecords: false,
      enableDecisions: false,
      enableFastResponses: false,
      enableGoalsSidebarLink: true,
      enableServerInfoDebugView: true,
      enablePaperclipDeveloperMode: true,
      enableSimplifiedEnglishInteractions: false,
      enableFirstTaskPlanProposal: false,
      enableQueuedMessageSteerCountdown: false,
      autoRestartDevServerWhenIdle: true,
      enableWorkspaceBranchReconcileForward: true,
      enableWorkspaceDirtyQuarantineRepair: false,
      enableOwnerInstanceAdmin: false,
      enablePrimaryAgentLinks: true,
      enableSandboxDuplexBridge: false,
      enableMcpTasks: false,
      enableAntigravitySwarm: false,
      enableRunnerPreviewIngress: false,
      enableWorktreeRunExecution: false,
      enableInteractiveDecisionViews: false,
      enableDreamdataConnector: false,
      enableCodeMode: false,
      worktreeRunExecutionActivatedAt: null,
      worktreeRunExecutionActivationInstanceId: null,
    });
  });

  it("keeps an instance admin's switched-off links guard when another stored setting is malformed", () => {
    const stored = { enablePrimaryAgentLinks: false, enableDecisions: "invalid" };
    expect(normalizeExperimentalSettings(stored).enablePrimaryAgentLinks).toBe(false);
    expect(normalizeExperimentalSettings({ enableDecisions: "invalid" }).enablePrimaryAgentLinks).toBe(true);
  });
});
