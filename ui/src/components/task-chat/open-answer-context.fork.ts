import { createContext } from "react";

/** The run that goes on after this answer: "Worked for" waits for the real end. */
export const TaskChatOpenAnswer = createContext<{ runId: string; answeredAtMs: number } | null>(null);

/** Runs that the person ended with Interrupt. Their ending reads "Stopped", as after Stop. */
export const TaskChatInterruptedRuns = createContext<ReadonlySet<string>>(new Set());
