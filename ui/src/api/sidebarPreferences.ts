import type {
  SidebarNavigationPins,
  SidebarOrderPreference,
  UpsertSidebarNavigationPins,
  UpsertSidebarOrderPreference,
} from "@paperclipai/shared";
import { api } from "./client";

export const sidebarPreferencesApi = {
  getCompanyOrder: () => api.get<SidebarOrderPreference>("/sidebar-preferences/me"),
  updateCompanyOrder: (data: UpsertSidebarOrderPreference) =>
    api.put<SidebarOrderPreference>("/sidebar-preferences/me", data),
  getProjectOrder: (companyId: string) =>
    api.get<SidebarOrderPreference>(`/companies/${companyId}/sidebar-preferences/me`),
  updateProjectOrder: (companyId: string, data: UpsertSidebarOrderPreference) =>
    api.put<SidebarOrderPreference>(`/companies/${companyId}/sidebar-preferences/me`, data),
  getNavigationPins: (companyId: string) =>
    api.get<SidebarNavigationPins>(`/companies/${companyId}/sidebar-preferences/me/navigation-pins`),
  updateNavigationPins: (companyId: string, data: UpsertSidebarNavigationPins) =>
    api.put<SidebarNavigationPins>(`/companies/${companyId}/sidebar-preferences/me/navigation-pins`, data),
};
