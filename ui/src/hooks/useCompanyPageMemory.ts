import { useEffect, useMemo, useRef } from "react";
import { useLocation, useNavigate } from "@/lib/router";
import { useCompany } from "../context/CompanyContext";
import { toCompanyRelativePath } from "../lib/company-routes";
import {
  getRememberedPathOwnerCompanyId,
  isRememberableCompanyPath,
  readRememberedCompanyPaths,
  rememberCompanyPath,
  sanitizeRememberedPathForCompany,
} from "../lib/company-page-memory";
import { useCompanyHomePath } from "./useCompanyHomePath";
import { useShortNavigation } from "./useShortNavigation";

/**
 * Remembers the last visited page per company and navigates to it on company switch.
 * Falls back to the company home (see `lib/company-home`) if no page was
 * previously visited for a company. With the short menus a switch always opens
 * the company home.
 */
export function useCompanyPageMemory() {
  const { companies, selectedCompanyId, selectedCompany, selectionSource } = useCompany();
  const location = useLocation();
  const navigate = useNavigate();
  const { path: homePath } = useCompanyHomePath();
  const short = useShortNavigation();
  const prevCompanyId = useRef<string | null>(selectedCompanyId);
  const rememberedPathOwnerCompanyId = useMemo(
    () =>
      getRememberedPathOwnerCompanyId({
        companies,
        pathname: location.pathname,
        fallbackCompanyId: prevCompanyId.current,
      }),
    [companies, location.pathname],
  );

  // Fork: this comes before the save below. A switch chooses the company and opens its home in one click, and both are now
  // drawn together, so the saved page must be read before the home is saved over it.
  // Navigate to saved path when company changes
  useEffect(() => {
    if (!selectedCompanyId) return;

    if (
      prevCompanyId.current !== null &&
      selectedCompanyId !== prevCompanyId.current
    ) {
      if (selectionSource !== "route_sync" && selectedCompany && short) {
        // The company's address alone waits until the person's home there is known, then opens it. Whoever
        // switched and went to a page of that company already is left where they are.
        const here = location.pathname.split("/")[1]?.toUpperCase();
        if (here !== selectedCompany.issuePrefix.toUpperCase()) {
          navigate(`/${selectedCompany.issuePrefix}`, { replace: true });
        }
      } else if (selectionSource !== "route_sync" && selectedCompany) {
        const paths = readRememberedCompanyPaths();
        const targetPath = sanitizeRememberedPathForCompany({
          path: paths[selectedCompanyId],
          companyPrefix: selectedCompany.issuePrefix,
          homePath,
        });
        navigate(`/${selectedCompany.issuePrefix}${targetPath}`, { replace: true });
      }
    }
    prevCompanyId.current = selectedCompanyId;
  }, [selectedCompany, selectedCompanyId, selectionSource, navigate, homePath, short, location.pathname]);

  const fullPath = location.pathname + location.search;
  // Save current path for current company on every location change.
  // Uses prevCompanyId ref so we save under the correct company even
  // during the render where selectedCompanyId has already changed.
  useEffect(() => {
    const companyId = rememberedPathOwnerCompanyId;
    const relativePath = toCompanyRelativePath(fullPath);
    if (companyId && isRememberableCompanyPath(relativePath)) {
      rememberCompanyPath(companyId, relativePath);
    }
  }, [fullPath, rememberedPathOwnerCompanyId]);
}
