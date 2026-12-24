type TaskChatInteractionCardComponent =
  typeof import("./TaskChatInteractionCard")["TaskChatInteractionCard"];

let resolved: TaskChatInteractionCardComponent | null = null;
let loading: Promise<TaskChatInteractionCardComponent> | null = null;

/** The cards' code when it has already loaded, so a chat can show its cards in its first frame. */
export function getResolvedTaskChatInteractionCard(): TaskChatInteractionCardComponent | null {
  return resolved;
}

export function loadTaskChatInteractionCard(): Promise<TaskChatInteractionCardComponent> {
  if (resolved) return Promise.resolve(resolved);
  loading ??= import("./TaskChatInteractionCard").then((module) => {
    resolved = module.TaskChatInteractionCard;
    return resolved;
  }).catch((error) => {
    // The early load is speculative. A caller after its failure starts a new import.
    loading = null;
    throw error;
  });
  return loading;
}
