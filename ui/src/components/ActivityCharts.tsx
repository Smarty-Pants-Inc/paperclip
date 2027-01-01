import { uiStyle } from "@/lib/ui-refresh";
import type { DashboardRunActivityDay, HeartbeatRun } from "@paperclipai/shared";
import { resolveTaskStatusPresentation, taskStatusIconProps, type TaskStatusPresentationInput } from "../lib/task-status-presentation";
import { taskStatusIconVar, taskStatusIconVarDefault } from "../lib/status-colors";

/* ---- Utilities ---- */

export function getLast14Days(): string[] {
  return Array.from({ length: 14 }, (_, i) => {
    const d = new Date();
    d.setDate(d.getDate() - (13 - i));
    return d.toISOString().slice(0, 10);
  });
}

function formatDayLabel(dateStr: string): string {
  const d = new Date(dateStr + "T12:00:00");
  return `${d.getMonth() + 1}/${d.getDate()}`;
}

function emptyRunDay(date: string): DashboardRunActivityDay {
  return { date, succeeded: 0, failed: 0, recovered: 0, other: 0, otherByStatus: {}, total: 0, failedByErrorCode: {} };
}

const runSegmentColors = {
  succeeded: "var(--status-task-icon-done)",
  recovered: "var(--status-task-todo)",
  failed: "var(--status-task-icon-blocked)",
  other: "var(--hex-737373)",
} as const;

const otherRunParts = [
  { label: "Waiting", color: "color-mix(in oklab, var(--status-task-icon-in_progress) 40%, transparent)", statuses: ["queued", "scheduled_retry"] },
  { label: "Working", color: "var(--status-task-icon-in_progress)", statuses: ["running"] },
  { label: "Stopped", color: runSegmentColors.other, statuses: ["cancelled", "interrupted"] },
];

/** Fork: the day's `other` runs by what they do. What the server doesn't split stays "Other". */
function otherRuns(entry: DashboardRunActivityDay) {
  const parts = otherRunParts.map(({ label, color, statuses }) =>
    ({ label, color, count: statuses.reduce((sum, status) => sum + (entry.otherByStatus?.[status] ?? 0), 0) }));
  const count = entry.other - parts.reduce((sum, part) => sum + part.count, 0);
  return [...parts, { label: "Other", color: runSegmentColors.other, count }].filter(part => part.count > 0);
}

// Compact per-day tooltip that also attributes failures to their error class.
function runDayTooltip(entry: DashboardRunActivityDay): string {
  const lines = [`${entry.date}: ${entry.total} run${entry.total === 1 ? "" : "s"}`];
  if (entry.succeeded > 0) lines.push(`  succeeded: ${entry.succeeded}`);
  if (entry.recovered > 0) lines.push(`  recovered: ${entry.recovered} (retry succeeded)`);
  if (entry.failed > 0) {
    lines.push(`  failed: ${entry.failed}`);
    const codes = Object.entries(entry.failedByErrorCode ?? {}).sort((a, b) => b[1] - a[1]);
    for (const [code, count] of codes) lines.push(`    ${code}: ${count}`);
  }
  for (const { label, count } of otherRuns(entry)) lines.push(`  ${label.toLowerCase()}: ${count}`);
  return lines.join("\n");
}

/* ---- Sub-components ---- */

function DateLabels({ days }: { days: string[] }) {
  return (
    <div className="flex gap-(--sz-3px) mt-1.5">
      {days.map((day, i) => (
        <div key={day} className="flex-1 text-center">
          {(i === 0 || i === 6 || i === 13) ? (
            <span className="text-(length:--text-nano) text-muted-foreground tabular-nums">{formatDayLabel(day)}</span>
          ) : null}
        </div>
      ))}
    </div>
  );
}

function ChartLegend({ items }: { items: { color: string; label: string }[] }) {
  return (
    <div className="flex flex-wrap gap-x-2.5 gap-y-0.5 mt-2">
      {items.map(item => (
        <span key={item.label} className="flex items-center gap-1 text-(length:--text-nano) text-muted-foreground">
          <span className="h-1.5 w-1.5 rounded-full shrink-0" style={{ backgroundColor: item.color }} />
          {item.label}
        </span>
      ))}
    </div>
  );
}

export function ChartCard({ title, subtitle, children }: { title: string; subtitle?: string; children: React.ReactNode }) {
  return (
    <div className="border border-border rounded-lg p-4 space-y-3">
      <div>
        <h3 className="text-xs font-medium text-muted-foreground">{title}</h3>
        {subtitle && <span className={uiStyle("text-(length:--text-nano) text-muted-foreground/60", "text-(length:--text-nano) text-muted-foreground")}>{subtitle}</span>}
      </div>
      {children}
    </div>
  );
}

/* ---- Chart Components ---- */

type RunChartProps =
  | { activity?: DashboardRunActivityDay[] | null; runs?: never }
  | { runs?: HeartbeatRun[] | null; activity?: never };

function aggregateRuns(runs: readonly HeartbeatRun[] = []): DashboardRunActivityDay[] {
  const days = getLast14Days();
  const grouped = new Map<string, DashboardRunActivityDay>();
  for (const day of days) grouped.set(day, emptyRunDay(day));
  for (const run of runs) {
    const day = new Date(run.createdAt).toISOString().slice(0, 10);
    const entry = grouped.get(day);
    if (!entry) continue;
    if (run.status === "succeeded") {
      entry.succeeded++;
    } else if (run.status === "failed" || run.status === "timed_out") {
      // A flat run list has no retry-chain linkage, so recovery can't be derived
      // here (the company dashboard computes it server-side). Attribute the
      // failure to its error class so the breakdown still renders.
      entry.failed++;
      const code = run.errorCode && run.errorCode.length > 0 ? run.errorCode : "unknown";
      entry.failedByErrorCode[code] = (entry.failedByErrorCode[code] ?? 0) + 1;
    } else {
      entry.other++;
      entry.otherByStatus = { ...entry.otherByStatus, [run.status]: (entry.otherByStatus?.[run.status] ?? 0) + 1 };
    }
    entry.total++;
  }
  return Array.from(grouped.values());
}

function resolveRunActivity(props: RunChartProps): DashboardRunActivityDay[] {
  if (Array.isArray(props.activity)) return props.activity;
  if (Array.isArray(props.runs)) return aggregateRuns(props.runs);
  return [];
}

export function RunActivityChart(props: RunChartProps) {
  const activity = resolveRunActivity(props);
  const days = activity.length > 0 ? activity.map((day) => day.date) : getLast14Days();
  const grouped = new Map(activity.map((day) => [day.date, day]));

  const maxValue = Math.max(...activity.map(v => v.total), 1);
  const hasData = activity.some(v => v.total > 0);
  const hasRecovered = activity.some(v => v.recovered > 0);

  if (!hasData) return <p className="text-xs text-muted-foreground">No runs yet</p>;

  const legendItems = [
    { color: runSegmentColors.succeeded, label: "Succeeded" },
    ...(hasRecovered ? [{ color: runSegmentColors.recovered, label: "Recovered" }] : []),
    { color: runSegmentColors.failed, label: "Failed" },
    ...[...otherRunParts, { color: runSegmentColors.other, label: "Other" }]
      .filter(({ label }) => activity.some(day => otherRuns(day).some(part => part.label === label))),
  ];

  return (
    <div>
      <div className="flex items-end gap-(--sz-3px) h-20">
        {days.map(day => {
          const entry = grouped.get(day) ?? emptyRunDay(day);
          const total = entry.total;
          const heightPct = (total / maxValue) * 100;
          return (
            <div key={day} className="flex-1 h-full flex flex-col justify-end" title={runDayTooltip(entry)}>
              {total > 0 ? (
                // Fork: the gaps shrink with a short bar, so that they never use up its colors.
                <div className="flex flex-col-reverse overflow-hidden" style={{ height: `${heightPct}%`, minHeight: 2, gap: "min(1px, 4%)" }}>
                  {entry.succeeded > 0 && <div style={{ flex: entry.succeeded, backgroundColor: runSegmentColors.succeeded }} />}
                  {entry.recovered > 0 && <div style={{ flex: entry.recovered, backgroundColor: runSegmentColors.recovered }} />}
                  {entry.failed > 0 && <div style={{ flex: entry.failed, backgroundColor: runSegmentColors.failed }} />}
                  {otherRuns(entry).map(({ label, color, count }) => <div key={label} style={{ flex: count, backgroundColor: color }} />)}
                </div>
              ) : (
                <div className="bg-muted/30 rounded-sm" style={{ height: 2 }} />
              )}
            </div>
          );
        })}
      </div>
      <DateLabels days={days} />
      <ChartLegend items={legendItems} />
    </div>
  );
}

const priorityColors: Record<string, string> = {
  critical: "var(--status-task-icon-blocked)",
  high: "var(--hex-f97316)",
  medium: "var(--hex-eab308)",
  low: "var(--hex-6b7280)",
};

const priorityOrder = ["critical", "high", "medium", "low"] as const;

export function PriorityChart({ issues }: { issues: { priority: string; createdAt: Date }[] }) {
  const days = getLast14Days();
  const grouped = new Map<string, Record<string, number>>();
  for (const day of days) grouped.set(day, { critical: 0, high: 0, medium: 0, low: 0 });
  for (const issue of issues) {
    const day = new Date(issue.createdAt).toISOString().slice(0, 10);
    const entry = grouped.get(day);
    if (!entry) continue;
    if (issue.priority in entry) entry[issue.priority]++;
  }

  const maxValue = Math.max(...Array.from(grouped.values()).map(v => Object.values(v).reduce((a, b) => a + b, 0)), 1);
  const hasData = Array.from(grouped.values()).some(v => Object.values(v).reduce((a, b) => a + b, 0) > 0);

  if (!hasData) return <p className="text-xs text-muted-foreground">No tasks</p>;

  return (
    <div>
      <div className="flex items-end gap-(--sz-3px) h-20">
        {days.map(day => {
          const entry = grouped.get(day)!;
          const total = Object.values(entry).reduce((a, b) => a + b, 0);
          const heightPct = (total / maxValue) * 100;
          return (
            <div key={day} className="flex-1 h-full flex flex-col justify-end" title={`${day}: ${total} issues`}>
              {total > 0 ? (
                <div className="flex flex-col-reverse gap-px overflow-hidden" style={{ height: `${heightPct}%`, minHeight: 2 }}>
                  {priorityOrder.map(p => entry[p] > 0 ? (
                    <div key={p} style={{ flex: entry[p], backgroundColor: priorityColors[p] }} />
                  ) : null)}
                </div>
              ) : (
                <div className="bg-muted/30 rounded-sm" style={{ height: 2 }} />
              )}
            </div>
          );
        })}
      </div>
      <DateLabels days={days} />
      <ChartLegend items={priorityOrder.map(p => ({ color: priorityColors[p], label: p.charAt(0).toUpperCase() + p.slice(1) }))} />
    </div>
  );
}

// Aggregate the same presentation as task rows, never raw blocked counts into
// a red series. Keep the existing backlog hue; run/priority charts are separate.
function statusColor(status: string): string {
  return status === "backlog" ? "var(--project-none)" : `var(${taskStatusIconVar[status] ?? taskStatusIconVarDefault})`;
}

const statusLabels: Record<string, string> = {
  todo: "To Do",
  in_progress: "In Progress",
  in_review: "In Review",
  done: "Done",
  blocked_lifecycle: "Needs a person",
  in_queue: "Waiting",
  paused: "Paused",
  monitoring: "Monitoring",
  idle: "Idle",
  cancelled: "Cancelled",
  backlog: "Backlog",
};

export function IssueStatusChart({ issues }: { issues: (TaskStatusPresentationInput & { createdAt: Date })[] }) {
  const days = getLast14Days();
  const allStatuses = new Set<string>();
  const grouped = new Map<string, Record<string, number>>();
  for (const day of days) grouped.set(day, {});
  for (const issue of issues) {
    const day = new Date(issue.createdAt).toISOString().slice(0, 10);
    const entry = grouped.get(day);
    if (!entry) continue;
    const { glyphStatus } = resolveTaskStatusPresentation(taskStatusIconProps(issue), "summary");
    entry[glyphStatus] = (entry[glyphStatus] ?? 0) + 1;
    allStatuses.add(glyphStatus);
  }

  const statusOrder = ["todo", "in_progress", "monitoring", "in_review", "idle", "done", "in_queue", "paused", "blocked_lifecycle", "cancelled", "backlog"].filter(s => allStatuses.has(s));
  const maxValue = Math.max(...Array.from(grouped.values()).map(v => Object.values(v).reduce((a, b) => a + b, 0)), 1);
  const hasData = allStatuses.size > 0;

  if (!hasData) return <p className="text-xs text-muted-foreground">No tasks</p>;

  return (
    <div>
      <div className="flex items-end gap-(--sz-3px) h-20">
        {days.map(day => {
          const entry = grouped.get(day)!;
          const total = Object.values(entry).reduce((a, b) => a + b, 0);
          const heightPct = (total / maxValue) * 100;
          return (
            <div key={day} className="flex-1 h-full flex flex-col justify-end" title={`${day}: ${total} issues`}>
              {total > 0 ? (
                <div className="flex flex-col-reverse gap-px overflow-hidden" style={{ height: `${heightPct}%`, minHeight: 2 }}>
                  {statusOrder.map(s => (entry[s] ?? 0) > 0 ? (
                    <div key={s} style={{ flex: entry[s], backgroundColor: statusColor(s) }} />
                  ) : null)}
                </div>
              ) : (
                <div className="bg-muted/30 rounded-sm" style={{ height: 2 }} />
              )}
            </div>
          );
        })}
      </div>
      <DateLabels days={days} />
      <ChartLegend items={statusOrder.map(s => ({ color: statusColor(s), label: statusLabels[s] ?? s }))} />
    </div>
  );
}

function successRateTooltip({ date, recovered, other }: DashboardRunActivityDay, succeeded: number, finished: number) {
  if (!finished && !other) return `${date}: no runs.`;
  const excluded = other === 1
    ? "was stopped or cut off, is waiting or still at work."
    : "were stopped or cut off, are waiting or still at work.";
  if (!finished) return `${date}: no run has finished yet. ${other} ${excluded}`;

  const percent = Math.floor(100 * succeeded / finished);
  const retries = recovered ? `, ${recovered} of them only on a later try` : "";
  const omitted = other ? ` Not counted: ${other} that ${excluded}` : "";
  return `${date}: ${percent}% of ${finished} finished run${finished === 1 ? "" : "s"} ended well${retries}.${omitted}`;
}

export function SuccessRateChart(props: RunChartProps) {
  const activity = resolveRunActivity(props);
  if (!activity.some(day => day.total > 0)) return <p className="text-xs text-muted-foreground">No runs yet</p>;
  // Dashboard buckets and the agent's run list both use UTC dates.
  const today = new Date().toISOString().slice(0, 10);
  const days = activity.map(day => day.date);

  return (
    <div>
      <div className="flex items-end gap-(--sz-3px) h-20">
        {activity.map(entry => {
          const succeeded = entry.succeeded + entry.recovered;
          const finished = succeeded + entry.failed;
          const rate = finished ? succeeded / finished : 0;
          const color = entry.date === today && finished < 10 ? runSegmentColors.other
            : rate >= 0.8 ? runSegmentColors.succeeded
            : rate >= 0.5 ? "var(--hex-eab308)" : runSegmentColors.failed;
          return (
            <div key={entry.date} className="flex-1 h-full flex flex-col justify-end" title={successRateTooltip(entry, succeeded, finished)}>
              {finished > 0 ? (
                <div style={{ height: `${rate * 100}%`, minHeight: 2, backgroundColor: color }} />
              ) : (
                <div className="bg-muted/30 rounded-sm" style={{ height: 2 }} />
              )}
            </div>
          );
        })}
      </div>
      <DateLabels days={days} />
    </div>
  );
}
