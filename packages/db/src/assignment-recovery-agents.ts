/** Used both before binding the server and when configuring writer connections.
 * Blank fields (including trailing commas) never enable change capture. */
export function assignmentRecoveryAgents(value = process.env.PAPERCLIP_ASSIGNED_RECOVERY_AGENTS): string[] {
  const ids = (value ?? "").split(",").map(id => id.trim().toLowerCase()).filter(Boolean);
  if (ids.some(id => !/^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(id))) {
    throw new Error("Expected comma-separated agent UUIDs in PAPERCLIP_ASSIGNED_RECOVERY_AGENTS");
  }
  return [...new Set(ids)].sort();
}
