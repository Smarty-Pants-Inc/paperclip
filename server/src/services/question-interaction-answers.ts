// Fork: the stored-only closed stamp for switched-off custom answers.
import { DISABLED_CUSTOM_ANSWER_STORAGE_STAMP, type AskUserQuestionsAnswer, type AskUserQuestionsInteraction, type AskUserQuestionsPayload, type IssueThreadInteraction, type PaperclipQuestionSetPayload } from "@paperclipai/shared";
import { parsePaperclipQuestionResponse, type PaperclipQuestionResponse } from "../vendor/paperclip-runner/index.js";
import { isAppQuestionCardKey } from "./mcp-elicitation.js";
import { validateQuestionPatterns } from "./question-pattern-validation.js";

<<<<<<< 2915f192afca5a8321ab6961344e19afa1918422
// Historical dual forms may offer a written answer only in storage; that pending answer path stays usable (new creation rejects the mismatch).
const takesWords = (stored?: AskUserQuestionsPayload["questions"][number]) => stored?.allowOther === true || Boolean(stored?.options.some((option) => option.freeText));

// Ours: an acknowledgement (the form's only question: required, one option, no written answer in either form) has one answer, so it gets no implicit Other.
const isAcknowledgement = ({ questionSet, questions }: AskUserQuestionsPayload, question: PaperclipQuestionSetPayload["questions"][number] | undefined) =>
  questionSet?.questions.length === 1 && question?.answerMode === "single_select" && question.required && question.options?.length === 1 && !question.customAnswer
    && !takesWords(questions.find((stored) => stored.id === question.id));
=======
// Ours: an acknowledgement (the form's only question: required, one option, no customAnswer) has one answer, so it gets no implicit Other.
const isAcknowledgement = (questionSet: PaperclipQuestionSetPayload | undefined, question: PaperclipQuestionSetPayload["questions"][number] | undefined) =>
  questionSet?.questions.length === 1 && question?.answerMode === "single_select" && question.required && question.options?.length === 1 && !question.customAnswer;
>>>>>>> fe4a5389cb8c9bcf60c717954d8e530a3fb9fe21

// A live provider or app question: its payload is the asker's, and the asker waits for the answer.
const isLiveQuestion = (payload: AskUserQuestionsPayload, idempotencyKey?: string | null) =>
  Boolean(payload.runtimeRequestId) || isAppQuestionCardKey(idempotencyKey) || Boolean(idempotencyKey?.startsWith("paperclip-runner-question:"));

// Ours: an acknowledgement asked with `none` has no one waiting for its answer: the answer is recorded and starts no run.
export const answerStartsNoRun = ({ payload, idempotencyKey, continuationPolicy }: Pick<AskUserQuestionsInteraction, "payload" | "idempotencyKey" | "continuationPolicy">) =>
<<<<<<< 2915f192afca5a8321ab6961344e19afa1918422
  continuationPolicy === "none" && !isLiveQuestion(payload, idempotencyKey) && isAcknowledgement(payload, payload.questionSet?.questions[0]);
=======
  continuationPolicy === "none" && !isLiveQuestion(payload, idempotencyKey) && isAcknowledgement(payload.questionSet, payload.questionSet?.questions[0]);
>>>>>>> fe4a5389cb8c9bcf60c717954d8e530a3fb9fe21

export function pendingReviewQuestionPayload(payload: AskUserQuestionsPayload, idempotencyKey?: string | null) {
  if (isLiveQuestion(payload, idempotencyKey)) return payload;
  // Fork: a switched-off custom answer is stored with an explicit stamp; only the stamp reads as closed, never a missing key. The stamp never leaves the server.
  const { disabledCustomAnswerStamp, ...basePayload } = payload;
  const closedQuestionIds = new Set(
    disabledCustomAnswerStamp?.stamp === DISABLED_CUSTOM_ANSWER_STORAGE_STAMP
      ? disabledCustomAnswerStamp.questionIds
      : [],
  );
  const canonical = new Map(basePayload.questionSet?.questions.map(question => [question.id, question]));
  // Stored disabled custom answers drop customAnswer {enabled:false} for rollback
  // safety. Only the exact normalizer stamp means closed; a missing key stays open.
  const closedByStorageMarker = (question: PaperclipQuestionSetPayload["questions"][number]) =>
    closedQuestionIds.has(question.id);
  return {
    ...basePayload,
    questions: basePayload.questions.map(question => {
      const source = canonical.get(question.id);
      const allowOther = source
        ? closedByStorageMarker(source) ? false : !isAcknowledgement(basePayload, source) && source.customAnswer?.enabled !== false
        : question.allowOther !== false;
      return { ...question, allowOther };
    }),
    // Fork: the review read is built from the payload without the stamp.
    ...(basePayload.questionSet ? { questionSet: {
      ...basePayload.questionSet,
      questions: basePayload.questionSet.questions.map(question => {
        if (question.answerMode === "text" || question.customAnswer) return question;
        if (closedByStorageMarker(question)) return { ...question, customAnswer: { enabled: false } };
        return isAcknowledgement(basePayload, question) ? question : { ...question, customAnswer: { enabled: true as const } };
      }),
    } } : {}),
  };
}

export function presentReviewQuestion(interaction: IssueThreadInteraction): IssueThreadInteraction {
  if (interaction.kind !== "ask_user_questions" || interaction.status !== "pending") return interaction;
  return { ...interaction, payload: pendingReviewQuestionPayload(interaction.payload, interaction.idempotencyKey) };
}

function parserQuestionSets(questionSet: PaperclipQuestionSetPayload, storageQuestions: AskUserQuestionsPayload["questions"]) {
  const answerableQuestionSet = {
    ...questionSet,
    questions: questionSet.questions.map((question) => {
      if (question.answerMode !== "text" && !question.customAnswer && takesWords(storageQuestions.find((entry) => entry.id === question.id))) {
        return { ...question, customAnswer: { enabled: true as const } };
      }
      return question;
    }),
  };
  // The portable parser uses JavaScript regexes. Validate all other fields
  // there, but run pattern matching only in a bounded, isolated worker.
  const withoutPatterns = {
    ...answerableQuestionSet,
    questions: answerableQuestionSet.questions.map((question) => {
      if (!question.textValidation) return question;
      const { pattern: _pattern, ...textValidation } = question.textValidation;
      return { ...question, textValidation };
    }),
  };
  return { answerableQuestionSet, withoutPatterns };
}

function prepareQuestionInteractionAnswers(
  questionSet: PaperclipQuestionSetPayload,
  answers: readonly AskUserQuestionsAnswer[],
  storageQuestions: AskUserQuestionsPayload["questions"],
) {
  const answerByQuestionId = new Map(answers.map((answer) => [answer.questionId, answer]));
  const response: PaperclipQuestionResponse = {
    schema: "paperclip.question_response.v1",
    answers: {},
  };
  for (const question of questionSet.questions) {
    const answer = answerByQuestionId.get(question.id);
    if (!answer) continue;
    if (question.answerMode === "text") {
      response.answers[question.id] = {
        ...(answer.otherText !== undefined && answer.otherText !== null
          ? { text: answer.otherText }
          : {}),
      };
    } else {
      const customOptionId = storageQuestions.find((entry) => entry.id === question.id)
        ?.options.find((option) => option.freeText)?.id ?? null;
      response.answers[question.id] = {
        selectedOptionIds: answer.optionIds.filter((optionId) => optionId !== customOptionId),
        ...(answer.otherText !== undefined && answer.otherText !== null
          ? { customText: answer.otherText }
          : {}),
      };
    }
  }
  const { answerableQuestionSet, withoutPatterns } = parserQuestionSets(questionSet, storageQuestions);
  const parsed = parsePaperclipQuestionResponse(withoutPatterns, response);
  const checks = answerableQuestionSet.questions.flatMap((question) => {
    const pattern = question.textValidation?.pattern;
    const answer = parsed.answers[question.id];
    const text = question.answerMode === "text" ? answer?.text : answer?.customText;
    return pattern !== undefined && text !== undefined ? [{ questionId: question.id, pattern, text }] : [];
  });
  return { parsed, checks };
}

/** Validate untrusted answers before persistence, including bounded patterns. */
export async function parseQuestionInteractionAnswers(
  questionSet: PaperclipQuestionSetPayload,
  answers: readonly AskUserQuestionsAnswer[],
  storageQuestions: AskUserQuestionsPayload["questions"],
): Promise<PaperclipQuestionResponse> {
  const { parsed, checks } = prepareQuestionInteractionAnswers(questionSet, answers, storageQuestions);
  await validateQuestionPatterns(checks);
  return parsed;
}

/** Codex limits one answer text in bytes. OpenCode and ACPX use the portable response contract instead. */
export const CODEX_ANSWER_TEXT_MAX_BYTES = 4_000;

/**
 * Whether a response, as it will be SENT (after masking, which can make a text longer), is still within the bound
 * provider's limits: the portable parser's checks without the person's patterns (they were checked on what the
 * person wrote), plus the Codex byte limit when required by the provider binding.
 */
export function deliveredQuestionResponseFits(questionSet: PaperclipQuestionSetPayload, storageQuestions: AskUserQuestionsPayload["questions"],
  response: PaperclipQuestionResponse, options: { codexTextLimit: boolean }): boolean {
  const { withoutPatterns } = parserQuestionSets(questionSet, storageQuestions);
  try {
    const parsed = parsePaperclipQuestionResponse(withoutPatterns, response);
    if (!options.codexTextLimit) return true;
    return Object.values(parsed.answers).every((answer) => {
      const texts = [(answer as { text?: unknown }).text, (answer as { customText?: unknown }).customText];
      return texts.every((text) => typeof text !== "string" || Buffer.byteLength(text, "utf8") <= CODEX_ANSWER_TEXT_MAX_BYTES);
    });
  } catch {
    return false;
  }
}

/** Saved answers already passed pattern validation; delivery must not depend on worker capacity. */
export function parseSavedQuestionInteractionAnswers(
  questionSet: PaperclipQuestionSetPayload,
  answers: readonly AskUserQuestionsAnswer[],
  storageQuestions: AskUserQuestionsPayload["questions"],
): PaperclipQuestionResponse {
  return prepareQuestionInteractionAnswers(questionSet, answers, storageQuestions).parsed;
}
