// This is a deployment switch, not a cancellation of retention obligations.
// Automatic producers still record their work; only dispatch and manual requests stop.
export function connectionContentDeletionDisabled(): boolean {
  return process.env.PAPERCLIP_CONNECTION_CONTENT_DELETION?.trim().toLowerCase() === "off";
}
