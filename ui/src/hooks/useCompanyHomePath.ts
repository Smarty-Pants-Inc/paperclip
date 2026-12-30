import { DASHBOARD_HOME_PATH, RESPONSIBILITIES_HOME_PATH, resolveCompanyHomePath, type CompanyHomePath } from "@/lib/company-home";
import { useOwnAgentHome } from "./useOwnAgentHome";
import { useResponsibilitiesEnabled } from "./useResponsibilitiesEnabled";

/**
 * The company-relative home path (`/dashboard`, `/responsibilities`, or with the short
 * menus the chat with the person's own main agent). It is the one of `companyId`, or else of
 * the company in the address, or else of the selected one.
 *
 * Links keep the saved Responsibilities target while it is checked.
 * Redirects wait for `loaded` (or use `CompanyHomeRedirect`).
 */
export function useCompanyHomePath(companyId?: string | null): {
  path: CompanyHomePath; loaded: boolean; error: unknown; action: string; retry: () => void;
} {
  const flag = useResponsibilitiesEnabled({ forHome: true });
  const own = useOwnAgentHome(companyId, flag.loaded && !flag.enabled);
  const resolved = resolveCompanyHomePath(flag, own);
  return {
    path: resolved ?? (flag.enabled ? RESPONSIBILITIES_HOME_PATH : DASHBOARD_HOME_PATH),
    loaded: resolved !== null,
    error: flag.error ?? own?.error ?? null,
    action: (!flag.error && own?.action) || "load your settings",
    retry: () => { flag.retry(); own?.retry(); },
  };
}
