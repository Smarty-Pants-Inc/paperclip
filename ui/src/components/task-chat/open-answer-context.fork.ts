import { createContext } from "react";

/** Runs that the person ended with Interrupt. Their ending reads "Stopped", as after Stop. */
export const TaskChatInterruptedRuns = createContext<ReadonlySet<string>>(new Set());
