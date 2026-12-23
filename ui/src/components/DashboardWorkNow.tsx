// Fork: the lines under the dashboard's agent count. "Working" stands only for runs going now, never for an
// agent's status. Agents and tasks are counted on separate lines, so no line says which agent works on which task.
// No line names the server's run limit: `running` includes runs that the limit does not count.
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
  const { runningOnTasks, agentsRunning, waiting } = summary.runs;
  return (
    <span>
      <span className="block">
        {agentsRunning === 0 ? "No agents working now" : `${counted(agentsRunning, "agent")} working now`}
      </span>
      <span className="block">
        {summary.agents.paused} paused, {summary.agents.error} errors
      </span>
      {runningOnTasks > 0 ? <span className="block">{counted(runningOnTasks, "task")} being worked on now</span> : null}
      {waiting > 0 ? <span className="block">{counted(waiting, "task")} waiting</span> : null}
    </span>
  );
}
