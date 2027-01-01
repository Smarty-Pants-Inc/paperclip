import { expect, it } from "vitest";
import { instanceSettings } from "@paperclipai/db";
import { instanceSettingsRoutes } from "../routes/instance-settings.js";
import { boardHttp } from "./helpers/authenticated-routes.fork.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("instance settings service", () => {
  const ctx = useEmbeddedPostgres("experimental-settings-");

  it("ignores retired experimental flags without resetting current settings", async () => {
    const { userId } = await seedCompanyWithBoardAccess(ctx.db, "Experimental settings");
    const http = await boardHttp(ctx.db, userId, instanceSettingsRoutes(ctx.db));
    // A stored row from an older release can contain flags that a new PATCH would reject.
    const experimental = {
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
    };
    await ctx.db.insert(instanceSettings).values({ experimental }).onConflictDoUpdate({
      target: instanceSettings.singletonKey, set: { experimental },
    });
    const response = await http.get("/api/instance/settings/experimental").expect(200);
    expect(response.body).toEqual({
      enableEnvironments: true,
      enableNativeRunner: false,
      remoteWorkspaceStorageEnabled: true,
      enableStalledRunStop: false,
      enableAiConnectionRouters: false,
      enableManagedSandboxOnly: false,
      enableIsolatedWorkspaces: true,
      enableIsolatedWorkspacesByDefault: false,
      enableStreamlinedLeftNavigation: true,
      enableStreamlinedUi: true,
      enableApps: true,
      enableMcpAggregators: true,
      enablePrimaryAgentLinks: false,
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
      enableSmarts: false,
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
      enableSandboxDuplexBridge: false,
      enableMcpTasks: false,
      enableAntigravitySwarm: false,
      enableAssistantQuestionCards: false,
      enableAzureFoundry: false,
      enableDecisionPrioritization: false,
      enableRunnerPreviewIngress: false,
      enableWorktreeRunExecution: false,
      enableInteractiveDecisionViews: false,
      enableDreamdataConnector: false,
      enableCodeMode: false,
      worktreeRunExecutionActivatedAt: null,
      worktreeRunExecutionActivationInstanceId: null,
    });
  });
});
