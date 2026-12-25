import { z } from "zod";

export type ReasoningDisplay = "inline" | "folded";

/** Instance-personal presentation preference. Never changes company capabilities. */
export interface WorkspacePreference {
  userId: string;
  coordinatorWorkspaceEnabled: boolean;
  /** IANA time zone reported by the person's browser, or null when unknown. */
  timeZone: string | null;
  /** Show reasoning in each agent's chat, by agent id. An agent left out follows `reasoningDisplayDefault`.
   * Optional: a read saved by an earlier build has none. */
  reasoningDisplay?: Record<string, ReasoningDisplay>;
  /** Fork: this server's default for an agent left out (instance setting of the same name). Absent = Inline. */
  reasoningDisplayDefault?: ReasoningDisplay;
  /** Fork: this server's message boxes leave out Plan mode (instance setting of the same name). Absent = offered. */
  planModeHidden?: true;
  /** Fork: "/" leaves out the names of skills and routines (instance setting of the same name). Absent = listed. */
  skillCommandsHidden?: true;
  updatedAt: string | null;
}

export const WORKSPACE_PREFERENCE_TIME_ZONE_MAX_LENGTH = 64;

/** True when the runtime recognizes the value as an IANA time zone name. */
export function isValidIanaTimeZone(value: string): boolean {
  if (!value || value.length > WORKSPACE_PREFERENCE_TIME_ZONE_MAX_LENGTH) return false;
  try {
    new Intl.DateTimeFormat("en-US", { timeZone: value });
    return true;
  } catch {
    return false;
  }
}

export const updateWorkspacePreferenceSchema = z.object({
  coordinatorWorkspaceEnabled: z.boolean().optional(),
  timeZone: z.string().trim().min(1).max(WORKSPACE_PREFERENCE_TIME_ZONE_MAX_LENGTH)
    .refine(isValidIanaTimeZone, { message: "Use an IANA time zone such as America/Chicago" })
    .optional(),
  /** Sets one agent's entry; the other agents' entries stay as saved. With onlyIfUnset, an entry already saved wins. */
  reasoningDisplay: z.object({
    agentId: z.string().uuid(), display: z.enum(["inline", "folded"]), onlyIfUnset: z.literal(true).optional(),
  }).strict().optional(),
}).strict().refine(
  value => value.coordinatorWorkspaceEnabled !== undefined || value.timeZone !== undefined || value.reasoningDisplay !== undefined,
  { message: "Provide coordinatorWorkspaceEnabled, timeZone or reasoningDisplay" },
);

export type UpdateWorkspacePreference = z.infer<typeof updateWorkspacePreferenceSchema>;
