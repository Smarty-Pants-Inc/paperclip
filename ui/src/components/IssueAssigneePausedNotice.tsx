import { PauseCircle } from "lucide-react";
import { Link } from "@/lib/router";
import { agentUrl } from "@/lib/utils";
import { agentDisplayStatus, companyPauseControl, type AgentWithHolds } from "@/lib/agent-status-presentation";
import { InlineBanner } from "./InlineBanner";
import { Button } from "@/components/ui/button";

function isTerminalIssueDisposition(issueStatus: string | undefined): boolean {
  return issueStatus === "done" || issueStatus === "cancelled";
}

function isCompanyHold(reason: string | null) {
  return reason === "company_paused" || reason === "emergency_stop";
}

export function IssueAssigneePausedNotice({
  agent,
  companyState,
  issueStatus,
  onResume,
  resuming,
  paused,
}: {
  agent: AgentWithHolds | null;
  companyState?: "stopped" | "active";
  issueStatus: string | undefined;
  onResume?: () => Promise<void> | void;
  resuming?: boolean;
  /** Fork: who paused the agent and since when. */
  paused?: string | null;
}) {
  if (!agent || isTerminalIssueDisposition(issueStatus)) return null;
  if (agent.status !== "paused" && companyState !== "stopped") return null;

  // Company and roster reads can arrive in either order. Fall back to the roster without a company read.
  const inherited = isCompanyHold(agent.pauseReason) || Boolean(companyPauseControl(agent));
  if (companyState === "stopped" || (!companyState && inherited)) {
    return (
      <div data-testid="issue-assignee-paused-notice" className="mb-3">
        <InlineBanner tone="warning" icon={PauseCircle} compact>
          The company is stopped. Messages will wait until it resumes.
        </InlineBanner>
      </div>
    );
  }

  // Releasing the last hold during pausing leaves the agent paused until cleanup finishes.
  // A separate hold, including a manual one, still owns its usual action.
  const reason = companyState === "active" && (isCompanyHold(agent.pauseReason) || !agent.pauseReason)
    ? agent.lifecycleHolds?.find(hold => !isCompanyHold(hold)) ?? null
    : agent.pauseReason;
  if (companyState === "active" && !reason && (inherited || agent.lifecycleState === "pausing")) {
    return <InlineBanner tone="info" compact>The company has resumed. This agent is still finishing up.</InlineBanner>;
  }

  if (agentDisplayStatus(agent) === "verifying") {
    return <InlineBanner tone="info" compact title={<><Link className="underline" to={agentUrl(agent)}>{agent.name}</Link> is verifying.</>}>
      Work stays queued until verification finishes.
    </InlineBanner>;
  }

  // The queued turn and its inline connection card show other lifecycle steps.
  if (!reason && ["preparing", "resuming"].includes(agent.lifecycleState ?? "")) return null;

  // A freshly created agent is stored as paused with pauseReason "setup" until
  // its setup finishes. That is not an operator pause, so say what is actually
  // happening and point at the real recovery path instead of "Resume agent".
  if (reason === "setup") {
    // Only computer preparation advances on its own (matches NewAgentSetup).
    // A "verifying" or parked draft waits for the user to finish the wizard.
    const stillPreparing = ["preparing", "pausing"].includes(agent.lifecycleState ?? "");
    return (
      <div data-testid="issue-assignee-paused-notice" className="mb-3">
        <InlineBanner
          tone="info"
          compact
          title={
            <>
              <span className="font-medium">{agent.name}</span> is still being set up.
            </>
          }
          actions={
            stillPreparing ? undefined : (
              <Button size="sm" variant="outline" asChild>
                <Link to={agentUrl(agent)} data-testid="issue-assignee-finish-setup">
                  Finish setup
                </Link>
              </Button>
            )
          }
        >
          {stillPreparing
            ? "Its computer is being prepared. Runs start automatically when setup finishes."
            : "Its setup isn't finished yet. Finish setup to let it start runs."}
        </InlineBanner>
      </div>
    );
  }

  const isBudgetPause = reason === "budget";
  const canResume = Boolean(onResume) && !isBudgetPause && reason !== "company_archived";

  const title = isBudgetPause ? (
    <>
      <span className="font-medium">{agent.name}</span> is paused (budget).
    </>
  ) : (
    <>
      <span className="font-medium">{agent.name}</span> is paused.
    </>
  );

  const body = isBudgetPause
    ? "Messages won’t get a reply until this is resolved."
    : reason === "company_archived"
      ? "Messages won’t get a reply while this company is archived."
      : reason === "import"
        ? "Imported paused — resume to get replies."
        : "Messages won’t get a reply until resumed.";

  const actions = isBudgetPause ? (
    <Button size="sm" variant="outline" asChild>
      <Link to={`${agentUrl(agent)}/budgets`} data-testid="issue-assignee-paused-budget">
        Review budget
      </Link>
    </Button>
  ) : canResume ? (
    <Button
      size="sm"
      variant="outline"
      onClick={onResume}
      disabled={resuming}
      data-testid="issue-assignee-paused-resume"
    >
      {resuming ? "Resuming…" : "Resume agent"}
    </Button>
  ) : undefined;

  return (
    <div data-testid="issue-assignee-paused-notice" className="mb-3">
      <InlineBanner
        tone="warning"
        icon={PauseCircle}
        compact
        title={title}
        actions={actions}
      >
        {paused && !isBudgetPause ? `${paused} ${body}` : body}
      </InlineBanner>
    </div>
  );
}
