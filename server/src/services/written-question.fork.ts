import { paperclipQuestionSetPayloadSchema, questionSetToAskUserQuestionsPayload, type AskUserQuestionsPayload } from "@paperclipai/shared";

/**
 * The shared schema refuses a question with an empty list of choices, and `/ask` without choices once saved one.
 * Returns such a payload as a question answered in writing, its other fields kept, and any other payload as it is.
 * `/ask` saves through this, and a row saved before is read through it.
 */
export function readableQuestionPayload(raw: unknown): unknown {
  const payload = raw as Partial<AskUserQuestionsPayload> | null;
  const question = payload?.questions?.[0];
  if (!question || payload?.questions?.length !== 1 || payload.questionSet) return raw;
  if (!Array.isArray(question.options) || question.options.length > 0 || question.id !== "q1") return raw;
  if (typeof question.prompt !== "string") return raw;
  return {
    ...payload,
    ...questionSetToAskUserQuestionsPayload({
      schema: paperclipQuestionSetPayloadSchema.shape.schema.value,
      questions: [{ id: question.id, prompt: question.prompt.trim(), required: true, answerMode: "text" }],
    }),
  };
}

/** A text question's only option is a storage detail. A choice can itself open a text field. */
export function questionChoices(raw: unknown): string[] | undefined {
  const payload = raw as Partial<AskUserQuestionsPayload> | null;
  const first = payload?.questions?.[0];
  if (!Array.isArray(first?.options)) return;
  const form = payload?.questionSet?.questions;
  if (Array.isArray(form) && form.some((q) => q?.answerMode === "text" && q.id === first.id)) return;
  const labels = first.options.flatMap((option) => {
    const label = typeof option === "string" ? option : option?.label;
    return typeof label === "string" && label ? [label] : [];
  });
  return labels.length ? labels : undefined;
}
