import { type ReactNode } from "react";
import { ChevronRight } from "lucide-react";
import { AgentAvatar } from "@/components/AgentAvatar";
import {
  Instructions,
  ScheduleRow,
  StaticTriggerRow,
  WebhookRow,
  triggerTitle,
  type RoutinePageProps,
} from "@/components/routine-page/RoutinePage";
import {
  ROUTINE_STATE_LABELS,
  customRunRules,
  nextScheduledRun,
  routineAutomationState,
  routinePausedNotice,
  routineStatusDetail,
} from "@/components/routine-page/routine-summary";
import { TaskSummaryList } from "@/components/TaskSummaryList";
import { Button } from "@/components/ui/button";
import { Link } from "@/lib/router";
import { Radar, Terminal } from "lucide-react";
import { Foot, Group, Heading, Page, PageTitle } from "./parts";
import { OnOff } from "./routine-row";

/** A line of a group: its name at the left, what it holds at the right. */
function Line({ label, to, children }: { label: string; to?: string; children: ReactNode }) {
  const inner = (
    <>
      <span>{label}</span>
      <div>{children}</div>
      {to ? <ChevronRight className="fl-chev" size={16} aria-hidden /> : null}
    </>
  );
  return to ? <Link className="fl-item fl-line" to={to}>{inner}</Link> : <div className="fl-item fl-line">{inner}</div>;
}

/**
 * One routine in Float: today's page in one column of groups. Schedules, webhooks and instructions are the product's own
 * rows, so what they open and do is the same.
 */
export function FloatRoutinePage({
  routine,
  agent,
  project,
  responsibleUser,
  responsibilities,
  history,
  historyLoading = false,
  historyError,
  hasMoreHistory = false,
  loadingMoreHistory = false,
  onLoadMoreHistory,
  skippedRunCount = 0,
  instructionCommentCount,
  statusPending = false,
  onToggleActive,
  onEdit,
  onSaveSchedule,
  onRemoveSchedule,
  onSetTriggerPaused,
  onRemoveTrigger,
  removedTriggers = [],
  onRestoreTrigger,
  onOpenWebhook,
  onOpenInstructionComments,
  instructionsExpanded = false,
  renderInstructionsBody,
  historyLinkState,
}: RoutinePageProps) {
  const state = routineAutomationState(routine);
  const active = state === "active";
  const schedules = routine.triggers.filter((trigger) => trigger.kind === "schedule");
  const webhooks = routine.triggers.filter((trigger) => trigger.kind === "webhook");
  const standingCheck = routine.triggers.find((trigger) => trigger.kind === "heartbeat");
  const apiTrigger = routine.triggers.find((trigger) => trigger.kind === "api");
  const hasEnabledWebhook = webhooks.some((trigger) => trigger.enabled && !trigger.setupPending);
  const nextRun = active ? nextScheduledRun(routine.triggers) : null;
  const detail = routineStatusDetail({ state, nextRun, hasEnabledWebhook, hasStandingCheck: Boolean(standingCheck) });
  const notice = routinePausedNotice({ state, hasWebhooks: webhooks.length > 0, hasSchedule: schedules.some((trigger) => trigger.enabled) });
  const runRules = customRunRules(routine);
  const paused = (id: string) => (onSetTriggerPaused ? (value: boolean) => onSetTriggerPaused(id, value) : undefined);

  return (
    // The routine's page cancels the frame's padding around it; this gives it back, so both pages begin at one edge.
    <div className="fl-one"><Page>
      <PageTitle title={routine.title} note={routine.managedByPlugin ? `Managed by ${routine.managedByPlugin.pluginDisplayName}` : undefined} />

      <Group>
        <div className="fl-item fl-line">
          <span>
            On
            <small>{[active ? null : ROUTINE_STATE_LABELS[state], detail].filter(Boolean).join(" · ")}</small>
          </span>
          <OnOff
            on={active}
            disabled={statusPending || state === "archived" || state === "draft"}
            label="On"
            onFlip={() => onToggleActive(!active)}
          />
        </div>
        {agent ? (
          <Line label="Agent" to={`/agents/${agent.urlKey ?? agent.id}`}>
            <AgentAvatar agent={agent} size={20} />
            {agent.name}
          </Line>
        ) : (
          <Line label="Agent"><Button variant="outline" size="sm" onClick={onEdit}>Choose an agent</Button></Line>
        )}
      </Group>
      {state === "draft" ? <Foot>Choose a default agent to turn this routine on.</Foot> : null}

      <Heading>Repeats</Heading>
      <Group>
        <div className="fl-item fl-starts">
          {schedules.map((trigger) => (
            <ScheduleRow
              key={trigger.id}
              trigger={trigger}
              routineActive={active}
              onSave={(change) => onSaveSchedule(trigger.id, change)}
              onRemove={() => onRemoveSchedule(trigger.id)}
              onSetPaused={paused(trigger.id)}
            />
          ))}
          {webhooks.map((trigger) => (
            <WebhookRow key={trigger.id} trigger={trigger} routineActive={active} onOpen={() => onOpenWebhook(trigger)} />
          ))}
          {standingCheck ? (
            <StaticTriggerRow
              icon={Radar}
              title="Standing check"
              detail="Each time the agent wakes up"
              description="The agent carries out these instructions each time it wakes up and reports what it found. It never creates a task by itself."
              trigger={standingCheck}
              routineActive={active}
              onSetPaused={paused(standingCheck.id)}
              onRemove={onRemoveTrigger ? () => onRemoveTrigger(standingCheck) : undefined}
            />
          ) : null}
          {apiTrigger ? (
            <StaticTriggerRow
              icon={Terminal}
              title="API"
              detail="Started by an API call"
              description="Starts this routine when an app or agent calls the routine API."
              trigger={apiTrigger}
              routineActive={active}
              onSetPaused={paused(apiTrigger.id)}
              onRemove={onRemoveTrigger ? () => onRemoveTrigger(apiTrigger) : undefined}
            />
          ) : null}
          {removedTriggers.map((trigger) => (
            <p key={trigger.id} role="status" className="fl-removed">
              <span>{triggerTitle(trigger)} removed.</span>
              {onRestoreTrigger ? <Button type="button" variant="ghost" size="xs" onClick={() => onRestoreTrigger(trigger)}>Undo</Button> : null}
            </p>
          ))}
          {routine.triggers.length === 0 && removedTriggers.length === 0 ? (
            <p className="fl-removed">Doesn’t repeat. Runs only when you start it.</p>
          ) : null}
        </div>
      </Group>
      {notice ? <Foot>{notice}</Foot> : null}

      <div className="fl-group fl-text">
        <Instructions
          markdown={routine.description ?? ""}
          commentCount={instructionCommentCount}
          onOpenComments={onOpenInstructionComments}
          onEdit={onEdit}
          forceExpanded={instructionsExpanded}
          renderBody={renderInstructionsBody}
        />
      </div>

      <Heading>Last runs</Heading>
      <div className="fl-group fl-runs">
        {historyError && history.length === 0 ? (
          historyError
        ) : historyLoading ? (
          <p className="fl-removed" role="status">Loading tasks…</p>
        ) : history.length === 0 ? (
          <p className="fl-removed">No tasks yet. Each run creates a task here.</p>
        ) : (
          <TaskSummaryList issues={history} label="Tasks created by this routine" issueLinkState={historyLinkState} />
        )}
      </div>
      {historyError && history.length > 0 ? historyError : null}
      {hasMoreHistory && history.length > 0 ? (
        <Button variant="ghost" size="sm" className="mt-2" disabled={loadingMoreHistory} onClick={onLoadMoreHistory}>
          {loadingMoreHistory ? "Loading…" : "Load more"}
        </Button>
      ) : null}
      {skippedRunCount > 0 ? (
        <Foot>{skippedRunCount === 1 ? "1 run was" : `${skippedRunCount} runs were`} folded into a task that was still in progress.</Foot>
      ) : null}

      <Heading>About</Heading>
      <Group>
        <Line label="Responsible person">{responsibleUser?.name ?? "No one yet"}</Line>
        {project ? <Line label="Project" to={`/projects/${project.id}`}>{project.name}</Line> : <Line label="Project">No project</Line>}
        {responsibilities ? (
          responsibilities.length === 0 ? (
            <Line label="Responsibility">None</Line>
          ) : (
            responsibilities.map((responsibility) => (
              <Line key={responsibility.id} label="Responsibility" to={`/responsibilities/${responsibility.id}`}>
                {responsibility.title}
              </Line>
            ))
          )
        ) : null}
        {routine.variables.map((variable) => (
          <Line key={variable.name} label={`Asks for ${variable.label || variable.name}`}>
            {variable.defaultValue != null && variable.defaultValue !== ""
              ? `Usually ${String(variable.defaultValue)}`
              : variable.required ? "Required" : "Optional"}
          </Line>
        ))}
        {runRules.length > 0 ? <Line label="Run rules">{runRules.join(". ")}</Line> : null}
      </Group>
    </Page></div>
  );
}
