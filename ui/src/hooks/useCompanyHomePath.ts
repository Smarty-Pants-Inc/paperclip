import { DASHBOARD_HOME_PATH, RESPONSIBILITIES_HOME_PATH, resolveCompanyHomePath, type CompanyHomePath } from "@/lib/company-home";
import { useOwnAgentHome } from "./useOwnAgentHome";
import { useResponsibilitiesEnabled } from "./useResponsibilitiesEnabled";

/**
 * The company-relative home path (`/dashboard` or `/responsibilities`).
 *
 * Links keep the saved Responsibilities target while it is checked.
 * Redirects use `useCompanyHomeRedirectPath` (or `CompanyHomeRedirect`).
 */
export function useCompanyHomePath(): Home {
  return useHome(undefined, false);
}

/**
 * Where to send somebody who opens a company without naming a page. With the short menus that is the
 * chat with their own main agent, in `companyId`, or else in the company of the address, or else in the
 * selected one. Only what redirects asks this: it waits for `loaded`, and shows `error` with `retry`.
 */
export function useCompanyHomeRedirectPath(companyId?: string | null): Home {
  return useHome(companyId, true);
}

interface Home {
  path: CompanyHomePath; loaded: boolean; error: unknown; action: string; retry: () => void;
}

function useHome(companyId: string | null | undefined, redirects: boolean): Home {
  const flag = useResponsibilitiesEnabled({ forHome: true });
  const own = useOwnAgentHome(companyId, redirects && flag.loaded && !flag.enabled);
  const resolved = resolveCompanyHomePath(flag, own);
  return {
    path: resolved ?? (flag.enabled ? RESPONSIBILITIES_HOME_PATH : DASHBOARD_HOME_PATH),
    loaded: resolved !== null,
    error: flag.error ?? own?.error ?? null,
    action: (!flag.error && own?.action) || "load your settings",
    retry: () => { flag.retry(); own?.retry(); },
  };
}
