/** Host preparation only: this event neither starts a run nor proves provider work. */
export function initialWorkspaceSaveEvent(operationId: string) {
  return {
    eventType: "lifecycle", stream: "system", level: "info", message: "Saving the initial workspace snapshot",
    payload: { phase: "workspace.remote.initial_save", operationId },
  };
}
