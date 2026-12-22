// Fork: the lines under the dashboard's agent count. "Working" stands only for runs going now, never for an
// agent's status, so the task number equals the count of runs.
import type { DashboardSummary } from "@paperclipai/shared";

function counted(count: number, noun: string) {
  return `${count} ${noun}${count === 1 ? "" : "s"}`;
}

export function DashboardWorkNow({ summary }: { summary: DashboardSummary }) {
  // A server without `runs` keeps the line it had.
  if (!summary.runs) {
    return (
      <span>
        {summary.agents.running} running{", "}
        {summary.agents.paused} paused{", "}
        {summary.agents.error} errors
      </span>
    );
  }
  const { running, agentsRunning, waiting, limit } = summary.runs;
  return (
    <span>
      <span className="block">
        {running === 0
          ? "No agents working now"
          : `${counted(agentsRunning, "agent")} working on ${counted(running, "task")} now`}
      </span>
      <span className="block">
        {summary.agents.paused} paused, {summary.agents.error} errors
      </span>
      {waiting > 0 ? (
        <span className="block">
          {counted(waiting, "task")} waiting{limit === null ? "" : `: ${limit} at once is the limit`}
        </span>
      ) : null}
    </span>
  );
}
