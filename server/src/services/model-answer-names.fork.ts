import { z } from "zod";
import type { ModelAnswerName } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";

/**
 * Fork: the hosting operator's gateway can answer a saved model name with another model. The operator names those
 * here, so that pages print the model that answers. Display only: nothing that selects, bills or resumes reads it.
 * Unset or invalid means no renaming, and an unchanged health response.
 */
export const MODEL_ANSWER_NAMES_ENV = "PAPERCLIP_MODEL_ANSWER_NAMES";

const label = z.string().trim().min(1).max(60);
const answersSchema = z.array(z.object({
  saved: z.string().trim().min(1).max(120).regex(/^[^\s/]+$/),
  savedLabel: label,
  shown: label,
  since: z.string().datetime({ offset: true }),
}).strict()).max(30);

export function getModelAnswerNames(env: NodeJS.ProcessEnv | Record<string, string | undefined> = process.env): ModelAnswerName[] {
  const raw = env[MODEL_ANSWER_NAMES_ENV]?.trim();
  if (!raw) return [];
  try {
    return answersSchema.parse(JSON.parse(raw));
  } catch {
    logger.warn({ setting: MODEL_ANSWER_NAMES_ENV }, "Ignoring an invalid list of model answer names");
    return [];
  }
}
