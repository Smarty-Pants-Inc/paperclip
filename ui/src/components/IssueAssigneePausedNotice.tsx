import type { Agent } from "@paperclipai/shared";
import { PauseCircle } from "lucide-react";
import { Link } from "@/lib/router";
import { agentUrl } from "@/lib/utils";
import { agentDisplayStatus } from "@/lib/agent-status-presentation";
import { pausedOnItsOwn, useStoppedWithEverybody } from "@/lib/agent-holds";
import { InlineBanner } from "./InlineBanner";
import { Button } from "@/components/ui/button";

function isTerminalIssueDisposition(issueStatus: string | undefined): boolean {
  return issueStatus === "done" || issueStatus === "cancelled";
}

export function IssueAssigneePausedNotice({
  agent,
  issueStatus,
  onResume,
  resuming,
}: {
  agent: Agent | null;
  issueStatus: string | undefined;
  onResume?: () => Promise<void> | void;
  resuming?: boolean;
}) {
  const stoppedWithEverybody = useStoppedWithEverybody();
  if (!agent || agent.status !== "paused" || isTerminalIssueDisposition(issueStatus)) return null;

  if (agentDisplayStatus(agent) === "verifying") {
    return <InlineBanner tone="info" compact title={<><Link className="underline" to={agentUrl(agent)}>{agent.name}</Link> is verifying.</>}>
      Work stays queued until verification finishes.
    </InlineBanner>;
  }

  // The queued turn and its inline connection card show other lifecycle steps.
  if (!agent.pauseReason && ["preparing", "resuming"].includes(agent.lifecycleState ?? "")) return null;

  // A freshly created agent is stored as paused with pauseReason "setup" until
  // its setup finishes. That is not an operator pause, so say what is actually
  // happening and point at the real recovery path instead of "Resume agent".
  if (agent.pauseReason === "setup") {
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

  const isBudgetPause = agent.pauseReason === "budget";

  // No button while everybody is stopped; a budget pause keeps its own words.
  if (stoppedWithEverybody(agent) && !isBudgetPause) {
    const stays = pausedOnItsOwn(agent);
    return (
      <div data-testid="issue-assignee-paused-notice" className="mb-3">
        <InlineBanner
          tone="warning"
          icon={PauseCircle}
          compact
          title={
            <>
              <span className="font-medium">{agent.name}</span> {stays ? "stays paused," : "is paused."}
            </>
          }
        >
          {stays ? "also when the others go on." : "All agents are paused. Your messages are saved."}
        </InlineBanner>
      </div>
    );
  }

  const canResume = Boolean(onResume) && !isBudgetPause && agent.pauseReason !== "company_archived";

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
    : agent.pauseReason === "company_archived"
      ? "Messages won’t get a reply while this company is archived."
      : agent.pauseReason === "import"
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
        {body}
      </InlineBanner>
    </div>
  );
}
