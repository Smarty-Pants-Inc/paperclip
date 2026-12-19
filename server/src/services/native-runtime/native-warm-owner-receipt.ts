/** Finalization replaces the failure, not proof that this execution's warm owner ended.
 * Call with the locked coordinator when carrying the receipt through a finalizer write. */
export function warmOwnerEndReceipt(owner: {
  controllerBootId: string | null; controllerGeneration?: number; failureDetail?: unknown;
}) {
  if (!owner.controllerBootId || !owner.failureDetail || typeof owner.failureDetail !== "object") return null;
  const { warmSessionClosed: saved, warmSessionEnded: ended } = owner.failureDetail as Record<string, unknown>;
  // Older saved closes named the boot but not the generation. There are no legacy unsaved receipts.
  if (saved && typeof saved === "object" && "controllerBootId" in saved && saved.controllerBootId === owner.controllerBootId &&
      (!("controllerGeneration" in saved) || saved.controllerGeneration === owner.controllerGeneration)) return { warmSessionClosed: saved };
  if (ended && typeof ended === "object" && "controllerBootId" in ended && ended.controllerBootId === owner.controllerBootId &&
      "controllerGeneration" in ended && ended.controllerGeneration === owner.controllerGeneration &&
      "disposition" in ended && ended.disposition === "ended_not_saved") return { warmSessionEnded: ended };
  return null;
}
