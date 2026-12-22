import { useQuery } from "@tanstack/react-query";
import type { ModelAnswerName } from "@paperclipai/shared";
import { healthApi } from "@/api/health";
import { queryKeys } from "@/lib/queryKeys";

const NONE: readonly ModelAnswerName[] = [];

/** Fork: the operator's list from the health response the app already loads. Never fetches by itself. */
export function useModelAnswers(): readonly ModelAnswerName[] {
  return useQuery({ queryKey: queryKeys.health, queryFn: healthApi.get, enabled: false }).data?.modelAnswers ?? NONE;
}

/**
 * Fork: which model answers a saved name. `at` is the moment of a past run: before the change its own name is true.
 * A saved name is compared without its provider prefix ("paperclip/x" and "x" are the same name).
 */
export function modelAnswer(answers: readonly ModelAnswerName[], model: string | null | undefined, at?: string | Date | null) {
  const name = model?.trim().split("/").pop();
  if (!name) return undefined;
  const answer = answers.find(item => item.saved === name);
  return answer && at && new Date(at).getTime() < new Date(answer.since).getTime() ? undefined : answer;
}

export const savedNameNote = (answer: ModelAnswerName) => `Saved name: ${answer.savedLabel}`;

/** Settings and pickers name the model that answers and the saved name, because a choice there saves the latter. */
export function modelSettingLabel(answers: readonly ModelAnswerName[], model: string | null | undefined): string | undefined {
  const answer = modelAnswer(answers, model);
  return answer && `${answer.shown} (saved name: ${answer.savedLabel})`;
}

/** The same list of choices with those labels. The ids stay as they are. */
export function withAnswerNames<T extends { id: string; label: string }>(answers: readonly ModelAnswerName[], models: readonly T[]): T[] {
  return models.map(model => ({ ...model, label: modelSettingLabel(answers, model.id) ?? model.label }));
}

/** Totals can cover both sides of the change, so they name both. */
export function modelTotalsLabel(answers: readonly ModelAnswerName[], model: string): string {
  const answer = modelAnswer(answers, model);
  if (!answer) return model;
  const day = new Date(answer.since).toLocaleDateString(undefined, { month: "short", day: "numeric" });
  return `${answer.shown} (${answer.savedLabel} until ${day})`;
}
