import { useReducer, useRef } from "react";
import { RUN_STARTUP_STAGES, type LiveEvent, type RunStartupStage } from "@paperclipai/shared";
import { runStartupStageLabel, STARTUP_LABEL_SHOW_DELAY_MS } from "@/components/task-chat/run-startup-stage";
import { useCompanyLiveEvent, useTranscriptLiveStream } from "@/context/LiveUpdatesProvider";
import type { LiveStep, StepKind } from "./live-steps";

/**
 * The steps of a run's start, each with the moment the server began it. A step that lasted 300 ms or more gets its
 * words, also when it's already over: its length decides, not whether the page happened to look. The start only goes
 * forward, so an older read that comes in late never replaces a newer step.
 */
type StartKey = RunStartupStage | "fetching_code";
interface StartStep { key: StartKey; order: number; at: number; seenAt: number }
interface Start { steps: StartStep[]; order: number; overAt: number | null; resumed: boolean; attempt: number }

/** Not steps: they cover the current one while the run waits. */
export const isStartWait = (stage: RunStartupStage | null | undefined) => stage === "saving_last_turn" || stage === "computer_not_responding";
const KIND: Partial<Record<StartKey, StepKind>> = {
  getting_ready: "ready", starting_environment: "wake", preparing_workspace: "bytes", fetching_code: "bytes",
  restoring_session: "session", connecting_tools: "tools", starting_agent: "start",
};
const orderOf = (stage: RunStartupStage) => RUN_STARTUP_STAGES.indexOf(stage);
/** Steps of the server in which code is brought in. The folder's own step is one only for a folder that comes from a repository. */
const FETCHES = new Set(["workspace.remote.repositories", "workspace.checkout.git_clone"]);
const fetchesCode = (step: unknown, method: unknown) => typeof step === "string" && (FETCHES.has(step) || (step === "workspace.remote.directory_prepare" && method === "git"));

const begin = (start: Start, key: StartKey, order: number, at: number) => {
  if (order <= start.order) return false;
  start.order = order;
  start.steps.push({ key, order, at, seenAt: Date.now() });
  return true;
};

export function useStartSteps({ companyId, issueId, runId, live, stage, resumed }: {
  companyId: string | null | undefined; issueId: string | null | undefined; runId: string | null; live: boolean;
  /** What the page's own reads say; the live events usually said it before. */
  stage: RunStartupStage | null; resumed: boolean;
}): Start | null {
  const starts = useRef(new Map<string, Start>());
  const [, changed] = useReducer((count: number) => count + 1, 0);
  const startOf = (id: string) => {
    let start = starts.current.get(id);
    if (!start) starts.current.set(id, start = { steps: [], order: -1, overAt: null, resumed: false, attempt: 0 });
    return start;
  };
  // The single steps go only to pages that ask for the run, and a run isn't read as a transcript before it has one.
  useTranscriptLiveStream(live && runId ? [runId] : [], { companyId, enabled: live && Boolean(runId) }, () => undefined);
  useCompanyLiveEvent((event: LiveEvent) => {
    const stageEvent = event.type === "heartbeat.run.startup_stage";
    if (!live || (!stageEvent && event.type !== "heartbeat.run.startup_step")) return;
    const { payload } = event;
    if (typeof payload.runId !== "string" || (payload.runId !== runId && payload.issueId !== issueId)) return;
    const start = startOf(payload.runId);
    const at = Date.parse(String(stageEvent ? payload.updatedAt : payload.startedAt)) || Date.now();
    let moved = false;
    if (!stageEvent) {
      const workspace = orderOf("preparing_workspace");
      if (start.order === workspace && fetchesCode(payload.step, payload.method)) moved = begin(start, "fetching_code", workspace + 0.5, at);
    } else if (payload.stage === null) {
      if (start.overAt === null) { start.overAt = at; moved = true; }
    } else if (!isStartWait(payload.stage as RunStartupStage)) {
      const order = orderOf(payload.stage as RunStartupStage);
      start.resumed ||= payload.sessionResumed === true;
      // A second try begins anew, and its steps are named like the first one's.
      if (order === 0 && (start.order > 0 || start.overAt !== null) && at > (start.overAt ?? start.steps.at(-1)!.at)) { start.steps = []; start.order = -1; start.overAt = null; start.attempt += 1; }
      if (order >= 0) moved = begin(start, payload.stage as RunStartupStage, order, at);
    }
    if (moved) changed();
  });
  if (!live || !runId) return null;
  const start = startOf(runId);
  start.resumed ||= resumed;
  if (stage && !isStartWait(stage)) begin(start, stage, orderOf(stage), Date.now());
  return start;
}

const asStep = (step: StartStep, resumed: boolean): LiveStep => ({
  id: `start:${step.key}`, kind: KIND[step.key] ?? "ready", startedAtMs: step.seenAt, endedAtMs: null,
  label: step.key === "fetching_code" ? "Fetching the project’s code" : runStartupStageLabel(step.key, resumed) ?? undefined,
});

/**
 * The next start step that has earned its words, after the one at `shown`, or the moment to look again. `reused`: no
 * computer was woken, so that step is none, and what follows it needs no delay.
 */
export function nextStartStep(start: Start, shown: number, reused: boolean, now: number): { index: number; step: LiveStep } | { dueAt: number } | null {
  const hidden = (step: StartStep | undefined) => reused && step?.key === "starting_environment";
  const atOnce = shown < 0 || hidden(start.steps[shown]);
  for (let index = shown + 1; index < start.steps.length; index += 1) {
    const step = start.steps[index]!;
    if (hidden(step)) continue;
    const endedAt = start.steps[index + 1]?.at ?? start.overAt;
    const lasted = endedAt === null ? now - step.seenAt : endedAt - step.at;
    if (atOnce || lasted >= STARTUP_LABEL_SHOW_DELAY_MS) return { index, step: asStep(step, start.resumed) };
    if (endedAt === null) return { dueAt: step.seenAt + STARTUP_LABEL_SHOW_DELAY_MS };
  }
  return null;
}
