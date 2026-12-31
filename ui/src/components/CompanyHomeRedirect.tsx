import { Navigate, useLocation } from "@/lib/router";
import { QueryErrorState } from "@/components/QueryView";
import { useCompanyHomeRedirectPath } from "@/hooks/useCompanyHomePath";

/**
 * Redirects to the company home (Dashboard, or Responsibilities when that
 * experiment is on). Renders nothing until the flag is known, so the user is
 * never sent to one home and then bounced to the other.
 *
 * `to` is company-relative; the router's `Navigate` applies the prefix.
 */
export function CompanyHomeRedirect() {
  const { path, loaded, error, action, retry } = useCompanyHomeRedirectPath();
  const location = useLocation();
  if (error) return <QueryErrorState error={error} size="page" action={action} onRetry={retry} />;
  if (!loaded) return null;
  // A second arrival at the same address is a new entry and must forward again.
  return <Navigate key={location.key} to={path} replace />;
}
