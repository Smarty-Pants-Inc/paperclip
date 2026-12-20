export interface SidebarOrderPreference {
  orderedIds: string[];
  updatedAt: Date | null;
}

/** A person's pinned sidebar items in one company, in order. `pins` is null until they first save. */
export interface SidebarNavigationPins {
  pins: string[] | null;
  updatedAt: Date | null;
}
