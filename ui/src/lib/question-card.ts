import { isFloat } from "@/float/float";
import type { AskUserQuestionsInteraction } from "@/lib/issue-thread-interactions";
import type { PaperclipQuestionResponse, PaperclipQuestionSet } from "@paperclipai/adapter-utils";

export function questionSetForInteraction(
  interaction: AskUserQuestionsInteraction,
): PaperclipQuestionSet {
  if (interaction.payload.questionSet) return interaction.payload.questionSet;
  return {
    schema: "paperclip.question_set.v1",
    ...(interaction.title ? { title: interaction.title } : {}),
    ...(interaction.payload.submitLabel
      ? { submitLabel: interaction.payload.submitLabel }
      : {}),
    questions: interaction.payload.questions.map((question) => {
      const freeText = question.options.find(
        (option) => option.freeText === true,
      );
      if (question.selectionMode === "single" && freeText && question.options.length === 1) {
        // Float draws no option here, so what the option says stands with the question.
        const help = isFloat() ? [question.helpText, freeText.label, freeText.description].filter((text) => text?.trim() && text.trim() !== question.prompt.trim()).join("\n\n") : question.helpText;
        return { id: question.id, prompt: question.prompt, helpText: help || undefined,
          required: question.required === true, answerMode: "text" as const };
      }
      return {
        id: question.id,
        prompt: question.prompt,
        ...(question.helpText ? { helpText: question.helpText } : {}),
        required: question.required === true,
        answerMode:
          question.selectionMode === "multi"
            ? ("multi_select" as const)
            : ("single_select" as const),
        options: question.options
          .filter((option) => option.freeText !== true)
          .map((option) => ({
            id: option.id,
            label: option.label,
            ...(option.description ? { description: option.description } : {}),
            ...(isFloat() && option.recommended ? { recommended: true } : {}), // Float shows the suggested one
          })),
        ...(freeText
          ? {
              customAnswer: {
                enabled: true as const,
                label: freeText.label,
                ...(freeText.description
                  ? { placeholder: freeText.description }
                  : {}),
              },
            }
          : { customAnswer: { enabled: question.allowOther !== false } }),
      };
    }),
  };
}

export function questionResponseForInteraction(
  interaction: AskUserQuestionsInteraction,
  questionSet: PaperclipQuestionSet,
): PaperclipQuestionResponse | null {
  if (!interaction.result?.answers) return null;
  return {
    schema: "paperclip.question_response.v1",
    answers: Object.fromEntries(
      interaction.result.answers.map((answer) => {
        const question = questionSet.questions.find(
          (candidate) => candidate.id === answer.questionId,
        );
        return [
          answer.questionId,
          question?.answerMode === "text"
            ? { ...(answer.otherText ? { text: answer.otherText } : {}) }
            : {
                selectedOptionIds: answer.optionIds,
                ...(answer.otherText ? { customText: answer.otherText } : {}),
              },
        ];
      }),
    ),
  };
}

// Ours: one required question with one option and no custom answer is an acknowledgement (a "Seen" card): one button.
// Only its shape decides, never its title, prompt or option text.
export function acknowledgementOption(questionSet: PaperclipQuestionSet) {
  const [question, ...more] = questionSet.questions;
  const [option, ...others] = question?.options ?? [];
  const single = question?.answerMode === "single_select" && question.required && !more.length && option && !others.length;
  return single && question.customAnswer?.enabled !== true ? option : null;
}

// Ours: only a card that has a stored question set is an acknowledgement. A card in the older format (a questions list) is
// drawn as plain Paperclip draws it, in the chat and in the Inbox alike, so a Seen line never opens a different card.
export function acknowledgementOfCard(interaction: AskUserQuestionsInteraction) {
  return interaction.payload.questionSet ? acknowledgementOption(interaction.payload.questionSet) : null;
}

export function hasTextConstraints(question: PaperclipQuestionSet["questions"][number]): boolean {
  const rules = question.textValidation;
  return Boolean(rules && (rules.pattern || rules.minLength != null || rules.maxLength != null
    || rules.inputType === "number" || rules.inputType === "integer"));
}
