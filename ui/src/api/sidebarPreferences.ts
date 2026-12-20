import type { SidebarOrderPreference, UpsertSidebarOrderPreference } from "@paperclipai/shared";
import { api } from "./client";

export const sidebarPreferencesApi = {
  getCompanyOrder: () => api.get<SidebarOrderPreference>("/sidebar-preferences/me"),
  updateCompanyOrder: (data: UpsertSidebarOrderPreference) =>
    api.put<SidebarOrderPreference>("/sidebar-preferences/me", data),
  getProjectOrder: (companyId: string) =>
    api.get<SidebarOrderPreference & { userId: string }>(`/companies/${companyId}/sidebar-preferences/me`),
  savePins: (companyId: string, expectedUserId: string, pinnedNavigation: string[], importOnly = false) =>
    api.put<SidebarOrderPreference>(`/companies/${companyId}/sidebar-preferences/me`, { expectedUserId, pinnedNavigation, importOnly }),
  updateProjectOrder: (companyId: string, data: UpsertSidebarOrderPreference) =>
    api.put<SidebarOrderPreference>(`/companies/${companyId}/sidebar-preferences/me`, data),
};
