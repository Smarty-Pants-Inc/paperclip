import type { PrimaryAgentLinkForPerson, PrimaryAgentPreference, UpdatePrimaryAgent, UpdatePrimaryAgentAnswers, UpdatePrimaryAgentListing } from "@paperclipai/shared";
import { api } from "./client";

/** conversationIssueId: the owner's one conversation with the agent when the viewer may read it (read only for them), else null. */
export interface PeoplePrimaryAgent { userId: string; userName: string | null; agentId: string; conversationIssueId: string | null }

export const primaryAgentApi = {
  listOthers: (companyId: string) => api.get<PeoplePrimaryAgent[]>(`/companies/${companyId}/primary-agents`),
  /** The agents the operator marks as principals' agents in this company; null while the mark is unset. */
  listPrincipals: (companyId: string) => api.get<{ agentIds: string[] | null }>(`/companies/${companyId}/principal-agents`),
  get: (companyId: string) => api.get<PrimaryAgentPreference>(`/companies/${companyId}/primary-agent/me`),
  /** An instance admin sets another named person's main agent. */
  setForPerson: (companyId: string, userId: string, body: UpdatePrimaryAgent) =>
    api.put<PrimaryAgentPreference>(`/companies/${companyId}/primary-agents/${encodeURIComponent(userId)}`, body),
  set: (companyId: string, body: UpdatePrimaryAgent) => api.put<PrimaryAgentPreference>(`/companies/${companyId}/primary-agent/me`, body),
  /** The signed-in person's own links from their primary agent here to their primary agents in other companies. */
  listMyLinks: (companyId: string) =>
    api.get<{ links: PrimaryAgentLinkForPerson[] }>(`/companies/${companyId}/primary-agent-links/me`),
  stopMyLink: (companyId: string, linkId: string) =>
    api.post<{ links: PrimaryAgentLinkForPerson[] }>(`/companies/${companyId}/primary-agent-links/me/${encodeURIComponent(linkId)}/stop`, {}),
  restartMyLink: (companyId: string, linkId: string) =>
    api.post<{ links: PrimaryAgentLinkForPerson[] }>(`/companies/${companyId}/primary-agent-links/me/${encodeURIComponent(linkId)}/restart`, {}),
  /** The signed-in person shows or hides their own main agent in other people's SMARTIES list. */
  setListing: (companyId: string, body: UpdatePrimaryAgentListing) =>
    api.put<PrimaryAgentPreference>(`/companies/${companyId}/primary-agent/me/listing`, body),
  /** The signed-in person lets their own main agent answer the cards and approvals that are theirs (off by default). */
  setAnswers: (companyId: string, body: UpdatePrimaryAgentAnswers) =>
    api.put<PrimaryAgentPreference>(`/companies/${companyId}/primary-agent/me/answers`, body),
};
