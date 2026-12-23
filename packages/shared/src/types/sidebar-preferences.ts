export interface SidebarOrderPreference {
  orderedIds: string[];
  pinnedNavigation?: string[] | null;
  updatedAt: Date | null;
}
