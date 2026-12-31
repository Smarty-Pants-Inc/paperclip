import { createContext } from "react";
import type { IssueThreadInteraction } from "@paperclipai/shared";

/** Saved questions, not a provider turn's end, own whether a person can answer. */
export const TaskChatQuestionInteractionsContext = createContext<readonly IssueThreadInteraction[]>([]);
