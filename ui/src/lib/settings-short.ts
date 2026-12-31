/**
 * The short Settings, shown when the operator hides `navigation.advanced`: six rows,
 * and one door called "Server" for what only whoever runs the server needs.
 *
 * Only where things are drawn changes. Every address keeps opening for whoever may
 * open it, and the server decides that as before.
 */
import { INSTANCE_SETTINGS_PATH_PREFIX } from "./instance-settings";

export const SETTINGS_HOME_PATH = `${INSTANCE_SETTINGS_PATH_PREFIX}/home`;
export const SERVER_PATH = `${INSTANCE_SETTINGS_PATH_PREFIX}/server`;
export const SERVER_GENERAL_PATH = `${SERVER_PATH}/general`;
export const PROFILE_PATH = `${INSTANCE_SETTINGS_PATH_PREFIX}/profile`;

export type SettingsRowKey =
  | "you"
  | "org"
  | "people"
  | "keys"
  | "connections"
  | "activity"
  | "server"
  | `plugin:${string}`;

const lower = (segments: readonly string[]) => segments.map((segment) => segment.toLowerCase());

/**
 * Pages outside `/company/…` that belong to Settings in the short version: Connections,
 * Activity and costs, and Skills behind the Server door. Chat setup and one app's own
 * pages keep the side list they have.
 */
export function isShortSettingsAreaPath(segments: readonly string[]): boolean {
  const [area, section] = lower(segments);
  if (area === "activity" || area === "skills") return true;
  return area === "apps" && section !== "chat" && section !== "app";
}

/** The row a page belongs to. `segments` is the address without the organization's prefix. */
export function settingsRowFor(segments: readonly string[], search = ""): SettingsRowKey | null {
  const [area, settings, page, sub] = lower(segments);
  if (area === "apps") return "connections";
  if (area === "activity") return "activity";
  if (area === "skills") return "server";
  if (area !== "company") return null;
  if (settings === "export" || settings === "import") return "server";
  if (settings !== "settings") return null;
  if (!page) return "org";
  if (page === "members" || page === "access" || page === "invites") return "people";
  // Outside vaults are the Keys page opened from behind the Server door.
  if (page === "secrets") return new URLSearchParams(search).get("tab") === "vaults" ? "server" : "keys";
  if (page === "connections" || page === "environments") return "server";
  if (page === "instance") {
    if (sub === "home") return null;
    if (sub === "profile") return "you";
    if (!sub || sub === "general" || sub === "heartbeats") return "org";
    return "server";
  }
  return `plugin:${page}`;
}

interface Crumb {
  label: string;
  href?: string;
}

/** The page names of the short Settings, for the trail on top and the window's title. */
export function shortSettingsCrumbs<T extends Crumb>(crumbs: T[]): T[] {
  const afterSettings = (index: number) => crumbs[index - 1]?.label === "Settings";
  const names: Record<string, string> = {
    Profile: "You",
    Members: "People",
    General: "Org",
    Connections: "Models and checks",
  };
  let changed = false;
  const renamed = crumbs.map((crumb, index) => {
    let label = crumb.label;
    let href = crumb.href;
    if (label === "Settings" && href === "/company/settings") href = SETTINGS_HOME_PATH;
    if (index === 0 && label === "Plugins" && (!href || href === "/apps")) label = "Connections";
    else if (index === 0 && label === "Audit" && (!href || href === "/activity")) label = "Activity and costs";
    else if (index === 0 && label === "Secrets" && crumbs.length === 1) label = "Keys";
    else if (afterSettings(index) && !href && Object.hasOwn(names, label)) label = names[label]!;
    if (label === crumb.label && href === crumb.href) return crumb;
    changed = true;
    return { ...crumb, label, href };
  });
  return changed ? renamed : crumbs;
}
