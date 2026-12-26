// Fork: the lists of a provider's events, in a file that imports nothing. Other lists are built from them while modules load,
// and a file with imports of its own may not have run by then.

export const PROVIDER_TURN_ACCEPTED_EVENT_TYPES = ["turn.accepted", "turn.started"] as const;
export const PROVIDER_PROGRESS_EVENT_TYPES = ["tool.execution.completed", "item.completed"] as const;

/** Events that mean the provider session opened or worked. Taking over the warm
 * process (`native.process_start_requested`) is not one of them. */
export const PROVIDER_WORK_EVENT_TYPES = ["harness.ready", "session.started", "session.resumed", "session.updated",
  "turn.submitted", ...PROVIDER_TURN_ACCEPTED_EVENT_TYPES, "turn.completed", "turn.failed", "provider.event", "provider.rpc_result",
  "tool.execution.started", "item.started", ...PROVIDER_PROGRESS_EVENT_TYPES];
