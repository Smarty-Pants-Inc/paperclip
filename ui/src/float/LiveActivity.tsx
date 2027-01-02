import { createContext, useCallback, useContext, useEffect, useLayoutEffect, useMemo, useReducer, useRef, useState, type ComponentProps, type ReactElement, type ReactNode } from "react";
import {
  AlignLeft, ArrowUp, ChevronRight, CircleAlert, CircleHelp, Clock, Download, FileText, Globe, History, MessageCircle, Pencil, Play, Plug, Power,
  Sparkles, Square, Terminal, type LucideIcon,
} from "lucide-react";
import type { ExecutionProjection, HeartbeatRunEvent, RunStartupStage } from "@paperclipai/shared";
import type { ToolCallTotals } from "@paperclipai/shared/tool-call-totals";
import type { TranscriptEntry } from "@/adapters";
import type { AvatarAgent } from "@/components/AgentAvatar";
import { taskChatLiveElapsed } from "@/components/task-chat/answer-clock";
import { RollingActivity, inWords, presentation } from "@/components/task-chat/TaskChatRunnerActivityGroup";
import { formatAnswerDuration } from "@/components/task-chat/TaskChatAnswerFooter";
import { TaskChatAgentIdentity, TaskChatAnswerIdentity } from "@/components/task-chat/TaskChatBubble";
import { taskChatRunHasContent } from "@/components/task-chat/TaskChatSessionLog";
import type { TaskChatStatusLine } from "@/components/task-chat/TaskChatStatusLine";
import type { TaskChatItem } from "@/components/task-chat/task-chat-model";
import { useTaskReferenceLabel } from "@/components/task-chat/task-reference";
import { transcriptToTaskChatItems } from "@/components/task-chat/transcript-adapter";
import { useWaitingToStart } from "@/components/task-chat/useWaitingToStart";
import { useSecondTick } from "@/hooks/useSecondTick";
import { Link } from "@/lib/router";
import { agentRouteRef } from "@/lib/utils";
import { agentDetailHref } from "@/pages/agent-detail-navigation";
import { isFloat } from "./float";
import { LiveLine } from "./LiveLine";
import { LiveSteps } from "./live-steps-context";
import { callIdOf, liveSteps, liveTotals, stepNow, toolEvents, type LiveStep, type StepKind } from "./live-steps";
import { liveActivityEnded, Totals } from "./RunTotals";
import { isStartWait, nextStartStep, useStartSteps } from "./start-steps";
import "./live-activity.css";

/*
 * What the agent does now, at the foot of its running turn: one row with the newest step and how long it takes, a place
 * for what moves, and one row with the totals and Stop. It takes the place of the line over the message field, whose
 * state it is given, so that both say the same about waits. Waiting is no work: the same two rows, and nothing moves.
 */

const ICON: Record<StepKind, LucideIcon> = {
  ready: ArrowUp, wake: Power, bytes: Download, session: History, tools: Plug, start: Play, think: Sparkles, read: FileText, cmd: Terminal, net: Globe,
  ask: MessageCircle, edit: Pencil, write: AlignLeft,
};
/** So many calls can come in a second that nobody could read them. Each one that shows stays this long; the ones between are only counted. */
const HOLD_MS = 300;
/** What the status line says while the agent works on its turn. The newest step says it better. */
const WORKING = new Set(["Thinking", "Working", "Running a command", "Reading a file", "Editing files", "Using a tool", "Writing the answer"]);
/** What it says before the turn began. The start's own steps, as the server began them, take over from it. */
const STARTING = new Set(["Getting ready", "Starting", "Preparing the workspace", "Connecting to the model", "Resuming your conversation",
  "Waking up", "Preparing workspace", "Restoring session", "Connecting tools", "Starting agent", "Resuming session"]);
/** A message on its way into the reply. */
const ARRIVING = new Set(["Message on its way", "Sending into this reply", "Sent into this reply"]);
/** A program that tells the page nothing of what it does. */
const BUSY: LiveStep = { id: "busy", kind: "start", label: "Working", startedAtMs: 0, endedAtMs: null };
const READY: LiveStep = { id: "start:getting_ready", kind: "ready", label: "Getting ready", startedAtMs: 0, endedAtMs: null };

/** Whether a run waits is told by its phase. A second try that already works keeps the first one's error as its cause. */
export function byPhase(execution: ExecutionProjection | null | undefined, runStatus: string | undefined) {
  if (!isFloat() || !execution?.cause) return execution;
  const works = ["working", "reconnecting"].includes(execution.phase) || (execution.phase === "queued" && (execution.label === "Queued" || runStatus === "running"));
  return works ? { ...execution, cause: null } : execution;
}

const Now = createContext<{ step: LiveStep | null; rest: string | null; resting: LucideIcon } | null>(null);

type Line = ComponentProps<typeof TaskChatStatusLine>;
interface Input {
  companyId: string | null | undefined;
  issueId: string | null | undefined;
  /** The status line as the thread would draw it over the message field, or nothing when nothing runs or waits. */
  line: ReactElement | null;
  run: { id: string; status: string; createdAt?: string | Date | null; startupStage?: RunStartupStage | null; startupSessionResumed?: boolean } | null;
  /** The run whose steps are counted: the one that works, or the one whose answer stands at the end. */
  countedRunId: string | null | undefined;
  execution: ExecutionProjection | null | undefined;
  entries: readonly TranscriptEntry[];
  /** The same entries as the thread has read them, where it read all of them. */
  items: readonly TaskChatItem[] | null;
  events: readonly HeartbeatRunEvent[] | undefined;
  /** What the running turn has shown so far: once there is something, it names its agent itself. */
  shown: readonly TaskChatItem[];
  /** The agent's turn hasn't begun. */
  starting: boolean;
  computerReused: boolean;
  agent: { name?: string | null; icon?: string | null; agent?: AvatarAgent | null };
  /** The newest message this reply answers, if the person who looks wrote it and the server has it. */
  ownSavedMessageAtMs: number | null;
  /** The run before this one on the same task. The server names none when that run's cleanup holds this one up. */
  previousRun: { runId: string; agentId: string } | null;
  /** The message field's own Stop. It keeps what stands in the field, and says there why a Stop failed. */
  onStop: (() => unknown) | undefined;
  stopping: boolean;
}
export interface Live {
  /** The Stop of the lower row can be pressed where it stands. Otherwise the message field shows its own. */
  stopInReach: boolean;
  foot(content: ReactNode): ReactNode;
  provide(content: ReactNode): ReactNode;
  totals(runId: string, answeredAtMs: number | null): ToolCallTotals | null;
}

/** Null without the Float look: the thread then draws its status line as always. */
export function useLiveActivity({ companyId, issueId, line, run, countedRunId, execution, entries, items, events, shown, starting, computerReused, agent, ownSavedMessageAtMs, previousRun, onStop, stopping }: Input): Live | null {
  const on = isFloat();
  const props = on ? line?.props as Line | undefined : undefined;
  const state = props?.state;
  const label = state?.label.replace(/[.…]+$/, "") ?? "";
  const started = run?.status === "running";
  const start = useStartSteps({ companyId, issueId, runId: run?.id ?? null, live: on && Boolean(run), stage: run?.startupStage ?? null, resumed: run?.startupSessionResumed === true });

  const runId = run?.id;
  const tools = useMemo(() => toolEvents(on && countedRunId ? events : undefined), [on, countedRunId, events]);
  const steps = useMemo(() => on && countedRunId ? liveSteps(items ?? transcriptToTaskChatItems(entries, { runId: countedRunId, running: true }), entries, tools) : [], [on, countedRunId, items, entries, tools]);
  const soFar = useMemo(() => liveTotals(steps, tools), [steps, tools]);
  // An answer's totals end with the answer, also while the same run goes on. The page keeps them until it is left.
  const counted = useRef(new Map<string, { steps: LiveStep[]; tools: ReturnType<typeof toolEvents> }>());
  if (on && countedRunId && steps.length) counted.current.set(countedRunId, { steps, tools });
  const totals = useCallback((id: string, answeredAtMs: number | null) => {
    const known = counted.current.get(id);
    if (!known) return null;
    const until = answeredAtMs ?? Infinity;
    const later = new Set(known.steps.flatMap((step) => step.startedAtMs > until ? [callIdOf(step.id)] : []));
    const sum = liveTotals(known.steps.filter((step) => step.startedAtMs <= until), { ...known.tools, calls: known.tools.calls.filter((call) => !later.has(call.id)) });
    // A finished run that is read in its short form has its words and none of its calls. Then only the server knows them.
    return sum.calls ? sum : null;
  }, []);

  const waitsForStart = Boolean(state) && !started && (label === "Getting ready" || label === "Starting" || ARRIVING.has(label));
  const waitingSince = waitsForStart ? (run?.createdAt ? new Date(run.createdAt).getTime() : ownSavedMessageAtMs) : null;
  const late = useWaitingToStart(waitsForStart, waitingSince);
  const startWait = started && starting && isStartWait(run?.startupStage);
  const attention = execution?.cause === "agent_setup_failed" || execution?.cause === "previous_run_cleanup_required" ? execution : null;
  const agentRef = agent.agent?.id ? agentRouteRef(agent.agent as { id: string }) : null;
  // The one thing to do about it, and it leads where its words say.
  const remedy = !attention || !agentRef ? null
    : attention.cause === "agent_setup_failed" ? { to: agentDetailHref(agentRef, "runtime"), words: "Open the agent’s setup" }
    : previousRun ? { to: `/agents/${encodeURIComponent(previousRun.agentId)}/runs/${previousRun.runId}`, words: "Open the previous run" }
    : { to: `/agents/${encodeURIComponent(agentRef)}/runs`, words: "Open the agent’s runs" };
  const works = Boolean(state?.working) && !stopping && !late && !startWait && !attention && (WORKING.has(label) || STARTING.has(label) || ARRIVING.has(label));
  const rest = !state || works ? null : stopping ? "Stopping" : attention ? attention.label : late ? "Waiting to start" : label;

  const arriving = works && ARRIVING.has(label) ? { id: `arriving:${label}`, kind: "session", label, startedAtMs: 0, endedAtMs: null } as const : null;
  const working = works && started && !(starting && !steps.some((step) => step.item)) ? steps.length || events?.length ? stepNow(steps) : BUSY : null;
  const now = useShownStep(run?.id ?? "", Boolean(state), works, arriving ?? working, started ? start : null, computerReused);
  const [open, setOpen] = useState(false);
  useEffect(() => setOpen(false), [runId]);

  const Resting = label.startsWith("Waiting for your answer") ? CircleHelp : attention ? CircleAlert : Clock;
  const pill = useMemo(() => (state ? { step: rest === null ? now : null, rest, resting: Resting } : null), [Boolean(state), now, rest, Resting]);
  const hasSteps = steps.some((step) => step.item);
  const fold = useMemo(() => (state && runId ? { runId, open } : null), [Boolean(state), runId, open]);

  // Its two upper parts go when the answer's own totals stand there. Said in the same render, so that they can take over.
  const above = useRef<HTMLDivElement>(null);
  const [stop, setStop] = useState<HTMLButtonElement | null>(null);
  const stopInReach = useInReach(stop);
  const ran = useRef<string | null>(null);
  if (state && started && runId) ran.current = runId;
  else if (!state && ran.current) {
    const foot = above.current?.querySelector(".fl-live-foot");
    if (foot) liveActivityEnded(ran.current, foot.getBoundingClientRect().top - above.current!.getBoundingClientRect().top);
    ran.current = null;
  }

  if (!on) return null;
  const activity = state ? (
    <div ref={above} className="fl-live" data-testid="live-activity" data-resting={rest !== null || undefined} data-attention={attention ? "" : undefined} data-step={rest === null ? now?.kind : undefined}>
      {taskChatRunHasContent(shown) || !agent.name ? null : <TaskChatAnswerIdentity>
        <TaskChatAgentIdentity agentName={agent.name} agentIcon={agent.icon} agent={agent.agent ?? undefined} at={props?.startedAtMs} />
      </TaskChatAnswerIdentity>}
      {rest !== null || !now ? (
        <div className="fl-live-rest" role="status"><Resting aria-hidden="true" /><span>{rest}</span></div>
      ) : (
        <button type="button" className="fl-live-now" disabled={!hasSteps} aria-expanded={open} aria-label={`${open ? "Hide" : "Show"} the steps so far`} onClick={() => setOpen(!open)}>
          <RollingActivity item={now} active row={(step, active) => <StepRow step={step} active={active} />} />
          {started ? <Seconds key={now.id} since={now} /> : null}
          <ChevronRight className="fl-live-more" aria-hidden="true" />
        </button>
      )}
      <LiveLine steps={steps} now={rest === null ? now : null} resting={rest !== null} />
      <div className="fl-live-foot">
        {attention ? <p className="fl-live-note">{attention.nextAction}</p>
          : !started && rest !== null && ownSavedMessageAtMs !== null ? <p className="fl-live-note">Your message is in. No need to send it again</p>
          : <Worked startedAtMs={started ? props?.startedAtMs ?? null : null} totals={started ? soFar : null} />}
        {remedy ? <Link className="fl-btn" to={remedy.to}>{remedy.words}</Link> : props?.waitAction ? <span className="fl-live-action">{props.waitAction}</span> : null}
        {onStop ? <button ref={setStop} type="button" className="fl-live-stop" aria-label="Stop" title="Stop this reply" disabled={stopping}
          onClick={() => void onStop()}><span><Square aria-hidden="true" /></span></button> : null}
      </div>
    </div>
  ) : null;
  return {
    stopInReach,
    foot: (content) => <>{content}{activity}</>,
    provide: (content) => <LiveSteps.Provider value={fold}><Now.Provider value={pill}>{content}</Now.Provider></LiveSteps.Provider>,
    totals,
  };
}

/**
 * Whether a finger reaches the button where it stands. In a low window with large letters the conversation is so short that
 * the button never comes out from under the title and the field; and for somebody who reads further up it's out of sight.
 */
function useInReach(element: HTMLButtonElement | null): boolean {
  const [reached, setReached] = useState(true);
  useLayoutEffect(() => {
    if (!element) return setReached(true);
    let timer: number | undefined;
    const look = () => {
      timer = undefined;
      if (!element.checkVisibility({ visibilityProperty: true })) return;
      const { left, right, top, bottom } = element.getBoundingClientRect();
      const x = (left + right) / 2;
      setReached([top + 6, (top + bottom) / 2, bottom - 6].every((y) => element.contains(document.elementFromPoint(x, y))));
    };
    // Not at every frame: a look makes the browser lay out the page.
    const later = () => { timer ??= window.setTimeout(look, 120); };
    look();
    const size = new ResizeObserver(later), sight = new IntersectionObserver(later, { threshold: [0, 0.5, 1] });
    for (let box: Element | null = element; box && box !== document.body; box = box.parentElement) size.observe(box);
    sight.observe(element);
    document.addEventListener("scroll", later, { capture: true, passive: true });
    return () => { window.clearTimeout(timer); size.disconnect(); sight.disconnect(); document.removeEventListener("scroll", later, { capture: true }); };
  }, [element]);
  return reached;
}

/** Which step the upper row shows. Each that shows stays for a moment; a start step that earned its words comes before what follows it. */
function useShownStep(runId: string, here: boolean, works: boolean, next: LiveStep | null, start: ReturnType<typeof useStartSteps>, reused: boolean): LiveStep | null {
  const shown = useRef<{ runId: string; step: LiveStep; at: number; start: number; attempt: number } | null>(null);
  const [, look] = useReducer((count: number) => count + 1, 0);
  const now = Date.now();
  let dueAt: number | null = null;
  const attempt = start?.attempt ?? 0;
  if (!here || (shown.current && shown.current.runId !== runId && shown.current.runId !== "")) shown.current = null;
  if (works) {
    const before = shown.current;
    // A second try begins its start anew. "Getting ready" isn't said again while the row still stands.
    const index = !before ? -1 : before.attempt === attempt ? before.start : 0;
    const earned = start ? nextStartStep(start, index, reused, now) : null;
    const candidate = earned && "step" in earned ? earned.step : next ?? (before ? null : READY);
    if (earned && "dueAt" in earned && !next) dueAt = earned.dueAt;
    const same = before && candidate && (candidate.id === before.step.id || (candidate.label !== undefined && candidate.label === before.step.label && candidate.kind === before.step.kind));
    // The same words go on: nothing rolls, and their seconds run on.
    if (same) shown.current = { ...before, runId, attempt, step: { ...candidate, id: before.step.id, startedAtMs: before.step.startedAtMs }, start: earned && "step" in earned ? earned.index : index };
    else if (candidate) {
      const readyAt = before ? before.at + HOLD_MS : 0;
      if (now >= readyAt) {
        const taken = earned && "step" in earned;
        shown.current = { runId, attempt, step: candidate, at: now, start: taken ? earned.index : start ? start.steps.length - 1 : index };
        if (taken) dueAt = now + HOLD_MS;
      } else dueAt = readyAt;
    }
  }
  useEffect(() => {
    if (dueAt === null) return;
    const timer = window.setTimeout(look, Math.max(0, dueAt - Date.now()) + 5);
    return () => window.clearTimeout(timer);
  });
  return shown.current?.step ?? null;
}

function StepRow({ step, active }: { step: LiveStep; active: boolean }) {
  const taskId = step.item?.kind === "tool" ? step.item.taskRefId : undefined;
  return taskId && !step.label ? <TaskStepRow step={step} active={active} taskId={taskId} /> : <StepWords step={step} active={active} />;
}
function TaskStepRow({ step, active, taskId }: { step: LiveStep; active: boolean; taskId: string }) {
  return <StepWords step={step} active={active} task={useTaskReferenceLabel(taskId)} />;
}
function StepWords({ step, active, task }: { step: LiveStep; active: boolean; task?: string }) {
  const Icon = ICON[step.kind];
  // Paperclip's own words for the call, as its folded row says them: always as something that goes on.
  const item = step.item && !step.label ? inWords(step.item) : null;
  // An app's tool comes as "<the server's own id of the app>:<tool>". The tool says it.
  const words = item ? presentation(item.kind === "tool" ? { ...item, rawName: item.rawName?.split(":").at(-1), status: "in_progress" } : item.kind === "protocol" && item.surface === "provider_activity" ? { ...item, status: "running" } : item, true, task) : null;
  const text = words ? [words.label, words.target?.replace(/^\$ /, "")].filter(Boolean).join(" ") : step.label;
  return (
    <span className="fl-live-step" data-kind={step.kind} data-active={active || undefined}>
      <Icon aria-hidden="true" /><span className="fl-live-words" title={text}>{text}</span>
    </span>
  );
}

/** Whole seconds, from the first full one on. What began before the page looked counts from its own begin. */
function Seconds({ since }: { since: LiveStep }) {
  const openedAt = useRef(Date.now());
  useSecondTick(true);
  const from = since.startedAtMs && openedAt.current - since.startedAtMs > LATE_MS ? since.startedAtMs : openedAt.current;
  const elapsed = Date.now() - from;
  return <span className="fl-live-seconds">{elapsed >= 1_000 ? formatAnswerDuration(elapsed) : ""}</span>;
}
/** News takes a moment, and two clocks differ a little: a step that began this shortly before it was seen began now. */
const LATE_MS = 3_000;

function Worked({ startedAtMs, totals }: { startedAtMs: number | null; totals: ToolCallTotals | null }) {
  useSecondTick(startedAtMs !== null);
  return <Totals time={formatAnswerDuration(taskChatLiveElapsed(startedAtMs))} totals={totals} />;
}

/** On the button that leads back to the end, for somebody who has scrolled up: what it does now stays in sight. */
export function LivePill() {
  const now = useContext(Now);
  if (!now || (!now.step && now.rest === null)) return null;
  return now.step ? <StepRow step={now.step} active={false} /> : <span className="fl-live-step"><now.resting aria-hidden="true" /><span className="fl-live-words">{now.rest}</span></span>;
}
export const useLivePill = () => useContext(Now) !== null;
