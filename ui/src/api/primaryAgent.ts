import type { PrimaryAgentPreference, UpdatePrimaryAgent } from "@paperclipai/shared";
import { api } from "./client";

export interface PeoplePrimaryAgent { userId: string; userName: string | null; agentId: string }

export const primaryAgentApi = {
  listOthers: (companyId: string) => api.get<PeoplePrimaryAgent[]>(`/companies/${companyId}/primary-agents`),
  get: (companyId: string) => api.get<PrimaryAgentPreference>(`/companies/${companyId}/primary-agent/me`),
  set: (companyId: string, body: UpdatePrimaryAgent) => api.put<PrimaryAgentPreference>(`/companies/${companyId}/primary-agent/me`, body),
};
