import { SMARTS_LIST_MAX_IDS, type CreateSmart, type Smart, type SmartsList } from "@paperclipai/shared";
import { api } from "./client";

/** `fresh`: an answer that was asked for before somebody lost access must not be the answer to what is asked afterwards. */
export const smartsApi = {
  list: (companyId: string, params: { q?: string; ids?: readonly string[]; cursor?: string } = {}, options?: { signal?: AbortSignal }) => {
    const search = new URLSearchParams();
    if (params.q) search.set("q", params.q);
    if (params.ids) search.set("ids", params.ids.join(","));
    if (params.cursor) search.set("cursor", params.cursor);
    const query = search.toString();
    return api.get<SmartsList>(`/companies/${companyId}/smarts${query ? `?${query}` : ""}`, { ...options, fresh: true });
  },
  /** Any number of ids, in as many requests as it takes. */
  named: async (companyId: string, ids: readonly string[], params: { q?: string } = {}, options?: { signal?: AbortSignal }): Promise<Smart[]> => {
    const parts = Array.from({ length: Math.ceil(ids.length / SMARTS_LIST_MAX_IDS) }, (_, n) =>
      ids.slice(n * SMARTS_LIST_MAX_IDS, (n + 1) * SMARTS_LIST_MAX_IDS));
    return (await Promise.all(parts.map(part => smartsApi.list(companyId, { ...params, ids: part }, options)))).flatMap(answer => answer.smarts);
  },
  get: (companyId: string, documentId: string, options?: { signal?: AbortSignal }) =>
    api.get<Smart>(`/companies/${companyId}/smarts/${encodeURIComponent(documentId)}`, { ...options, fresh: true }),
  create: (companyId: string, data: CreateSmart) => api.post<Smart>(`/companies/${companyId}/smarts`, data),
};
