// Fork: the lines under the dashboard's agent count. "Working" stands only for runs going now, never for an
// agent's status, so the task number equals the count of runs that belong to a task.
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
  const { running, runningOnTasks, agentsRunning, waiting, limit } = summary.runs;
  return (
    <span>
      <span className="block">
        {agentsRunning === 0
          ? "No agents working now"
          : runningOnTasks === 0
            ? `${counted(agentsRunning, "agent")} working now`
            : `${counted(agentsRunning, "agent")} working on ${counted(runningOnTasks, "task")} now`}
      </span>
      <span className="block">
        {summary.agents.paused} paused, {summary.agents.error} errors
      </span>
      {waiting > 0 ? (
        <span className="block">
          {/* The limit is named only when it is reached; it counts every run, with a task or without one. */}
          {counted(waiting, "task")} waiting{limit !== null && running >= limit ? `: limit of ${limit} reached` : ""}
        </span>
      ) : null}
    </span>
  );
}
