export const legacyPinKey = (userId: string) => `paperclip.coordinator.pinned-nav.v1:${encodeURIComponent(userId)}`;
export const taskPinKey = (companyId: string, id: string) => `task:${companyId}:${id}`;
export const agentChatPinKey = (companyId: string, agentId: string) => `agent-chat:${companyId}:${agentId}`;
export const projectPinKey = (project: { companyId: string; id: string }) => `project:${project.companyId}:${project.id}`;
/** A pinned Smart. It's the document's id, so the pin outlives a new title. */
export const documentPinKey = (companyId: string, documentId: string) => `document:${companyId}:${documentId}`;
const DOCUMENT_ID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
/** The pinned Smarts of one company, in the person's own order. */
export function pinnedDocumentIds(companyId: string, pins: readonly string[]): string[] {
  const prefix = documentPinKey(companyId, "");
  return pins.flatMap(key => key.startsWith(prefix) && DOCUMENT_ID.test(key.slice(prefix.length)) ? [key.slice(prefix.length)] : []);
}
