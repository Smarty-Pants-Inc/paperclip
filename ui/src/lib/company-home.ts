/**
 * The company home: where the app lands when no other page was asked for
 * (company root, company switch, a gated page whose flag is off).
 *
 * Dashboard is home by default. With the experimental Responsibilities flag
 * on, the Responsibilities overview is home and Dashboard moves to a
 * secondary position. With the short menus (the operator hides
 * `navigation.advanced`), the person's own main agent is home instead of Dashboard,
 * when they have one. This is the only place that decision is made.
 */
export const DASHBOARD_HOME_PATH = "/dashboard";
export const RESPONSIBILITIES_HOME_PATH = "/responsibilities";

export type CompanyHomePath = typeof DASHBOARD_HOME_PATH | typeof RESPONSIBILITIES_HOME_PATH | `/chats/${string}`;

/** The person's own main agent, asked for only with the short menus. `agentRef` null: they have none. */
export interface OwnAgentHome {
  loaded: boolean;
  agentRef: string | null;
}

/**
 * Company-relative home path, or `null` while an answer is still loading so
 * callers can wait instead of redirecting to the wrong page and back.
 */
export function resolveCompanyHomePath(
  flag: { enabled: boolean; loaded: boolean },
  own?: OwnAgentHome,
): CompanyHomePath | null {
  if (!flag.loaded) return null;
  if (flag.enabled) return RESPONSIBILITIES_HOME_PATH;
  if (!own) return DASHBOARD_HOME_PATH;
  if (!own.loaded) return null;
  return own.agentRef ? `/chats/${encodeURIComponent(own.agentRef)}` : DASHBOARD_HOME_PATH;
}
