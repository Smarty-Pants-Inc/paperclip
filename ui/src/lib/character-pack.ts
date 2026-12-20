// The fork ships no character pack; a brand pack's build replaces this file with its live module, in this shape.
// Without one, a set that is not cap-v1 cannot draw live, and AgentCharacter shows its still (its onError path).
const missing = (): never => { throw new Error("No character pack in this build"); };
export const runtime: Pick<typeof import("@paperclipai/shared/cliplab/runtime"), "createCharacter"> = { createCharacter: missing };
export const library: Pick<typeof import("@paperclipai/shared/cliplab/definition"), "characterDefinition" | "animationId"> = { characterDefinition: missing, animationId: missing };
