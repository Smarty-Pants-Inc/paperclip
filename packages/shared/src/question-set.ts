import type { AskUserQuestionsPayload, PaperclipQuestionSetPayload } from "./types/issue.js";

function syntheticOptionId(existing: readonly string[], preferred: string): string {
  const ids = new Set(existing);
  let candidate = preferred;
  for (let suffix = 2; ids.has(candidate); suffix += 1) candidate = `${preferred}_${suffix}`;
  return candidate;
}

/** Project a complete canonical form into the legacy storage/answer contract. */
export function questionSetToAskUserQuestionsPayload(
  questionSet: PaperclipQuestionSetPayload,
): AskUserQuestionsPayload {
  return {
    version: 1,
    ...(questionSet.title ? { title: questionSet.title.slice(0, 240) } : {}),
    ...(questionSet.submitLabel ? { submitLabel: questionSet.submitLabel.slice(0, 120) } : {}),
    questionSet,
    questions: questionSet.questions.map((question) => {
      const options = (question.options ?? []).map(({ id, label, description }) => ({
        id, label, ...(description !== undefined ? { description } : {}),
      }));
      const freeTextOption = question.answerMode === "text"
        ? {
            id: "paperclip_text_answer",
            label: question.header || "Type an answer",
            ...(question.textValidation?.inputType
              ? { description: `Expected ${question.textValidation.inputType} input` } : {}),
            freeText: true as const,
          }
        : question.customAnswer?.enabled
          ? {
              id: syntheticOptionId(options.map((option) => option.id), "paperclip_custom_answer"),
              label: question.customAnswer.label || "Other",
              ...(question.customAnswer.placeholder !== undefined
                ? { description: question.customAnswer.placeholder } : {}),
              freeText: true as const,
            }
          : null;
      return {
        id: question.id,
        prompt: question.prompt,
        ...((question.helpText || question.header) ? { helpText: question.helpText ?? question.header } : {}),
        selectionMode: question.answerMode === "multi_select" ? "multi" : "single",
        required: question.required,
        allowOther: freeTextOption !== null,
        options: freeTextOption ? [...options, freeTextOption] : options,
      };
    }),
  };
}


// Fork: a switched-off custom answer is stored with an explicit stamp; only the stamp reads as closed, never a missing key.
export const DISABLED_CUSTOM_ANSWER_STORAGE_STAMP =
  "paperclip.ask_user_questions.v1.disabled-custom-answer" as const;

// Fork: drop customAnswer {enabled: false} for the previous build, write allowOther: false and the stamp for those questions only; a caller's stamp is kept only when it matches.
/**
 * Normalize a question interaction payload before it is stored. `enabled: false`
 * has the same meaning as an omitted custom answer, and older builds only read
 * `{ enabled: true }` when customAnswer is present. Drop the disabled object,
 * keep the legacy closed flag explicit, and stamp only those questions so a
 * read can never mistake an older stored card that is missing a key for closed.
 */
export function normalizeAskUserQuestionsPayloadForStorage(
  payload: AskUserQuestionsPayload,
): AskUserQuestionsPayload {
  const hasStamp = payload.disabledCustomAnswerStamp !== undefined;
  if (!payload.questionSet) {
    if (!hasStamp) return payload;
    const { disabledCustomAnswerStamp: _stamp, ...rest } = payload;
    return rest;
  }
  const questionSet = payload.questionSet;
  const derivedQuestionIds = questionSet.questions
    .filter((question) => question.customAnswer?.enabled === false)
    .map((question) => question.id);
  const incomingStamp = payload.disabledCustomAnswerStamp;
  const incomingQuestionIds = incomingStamp?.stamp === DISABLED_CUSTOM_ANSWER_STORAGE_STAMP
    && new Set(incomingStamp.questionIds).size === incomingStamp.questionIds.length
    && incomingStamp.questionIds.every((questionId) => {
      const canonical = questionSet.questions.find((question) => question.id === questionId);
      const legacy = payload.questions.find((question) => question.id === questionId);
      return canonical !== undefined && canonical.customAnswer === undefined && legacy?.allowOther === false;
    })
    ? incomingStamp.questionIds
    : [];
  const disabledQuestionIds = derivedQuestionIds.length > 0 ? derivedQuestionIds : incomingQuestionIds;
  if (disabledQuestionIds.length === 0 && !hasStamp) return payload;
  if (derivedQuestionIds.length === 0 && incomingQuestionIds.length > 0) return payload;
  const { disabledCustomAnswerStamp: _stamp, ...base } = payload;
  if (disabledQuestionIds.length === 0) return base;
  const disabled = new Set(disabledQuestionIds);
  return {
    ...base,
    questions: base.questions.map((question) =>
      disabled.has(question.id) ? { ...question, allowOther: false } : question),
    questionSet: {
      ...questionSet,
      questions: questionSet.questions.map((question) => {
        if (!disabled.has(question.id)) return question;
        const { customAnswer: _customAnswer, ...rest } = question;
        return rest;
      }),
    },
    disabledCustomAnswerStamp: {
      stamp: DISABLED_CUSTOM_ANSWER_STORAGE_STAMP,
      questionIds: disabledQuestionIds,
    },
  };
}

export function onboardingWelcomeQuestionPayload(): AskUserQuestionsPayload {
  return questionSetToAskUserQuestionsPayload({
    schema: "paperclip.question_set.v1",
    submitLabel: "Continue",
    questions: [{
      id: "what_next",
      prompt: "What would you like to do first?",
      helpText: "If you choose the goals interview, I’ll use your signup name and email to look for public information about your work.",
      answerMode: "single_select",
      required: true,
      options: [
        { id: "interview", label: "Interview me about my goals", recommended: true },
        { id: "show_capabilities", label: "Tell me what Paperclip can do" },
        { id: "do_task", label: "Help me accomplish a task" },
      ],
    }, {
      id: "task_description",
      prompt: "Describe the task you want help with",
      answerMode: "text",
      required: false,
    }],
  });
}
