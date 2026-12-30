import { useContext } from "react";
import { QueryClientContext, useQuery } from "@tanstack/react-query";
import { useCompanyListQuery } from "@/api/companies-query";
import { useCompany } from "@/context/CompanyContext";
import { companyAgentsQuery } from "@/lib/company-agents-query";
import type { OwnAgentHome } from "@/lib/company-home";
import { useParams } from "@/lib/router";
import { agentRouteRef } from "@/lib/utils";
import { usePrimaryAgent } from "./usePrimaryAgent";
import { useShortMenus } from "./useShortMenus";

/** `action` names what could not be read, for the error page. */
type Answer = OwnAgentHome & { error: unknown; action?: string; retry: () => void };

function useAnswer(companyIdGiven: string | null | undefined, wanted: boolean): Answer | undefined {
  const { short } = useShortMenus();
  const { selectedCompanyId, loading } = useCompany();
  const { companyPrefix } = useParams<{ companyPrefix?: string }>();
  // The company of the page's address comes first: the selected one follows it a moment later.
  const prefix = companyIdGiven === undefined ? companyPrefix?.toUpperCase() : undefined;
  const list = useCompanyListQuery({ enabled: short && wanted && !!prefix, retry: 1 });
  const companyId = companyIdGiven !== undefined ? companyIdGiven
    : prefix
      ? list.data?.companies.find((company) => company.issuePrefix.toUpperCase() === prefix)?.id ?? null
      : selectedCompanyId;
  const asked = short && wanted ? companyId : null;
  const preference = usePrimaryAgent(asked);
  const agentId = preference.data?.primaryAgentId ?? null;
  const roster = useQuery({ ...companyAgentsQuery(asked!), enabled: !!asked && !!agentId });
  if (!short || !wanted) return undefined;
  const retry = () => {
    void preference.retry();
    if (asked && agentId) void roster.refetch();
  };
  const answer = (loaded: boolean, agentRef: string | null) => ({ loaded, agentRef, error: null, retry });
  if (prefix && !companyId) {
    // The list this browser saved can be older than the company in the address, so nothing is
    // decided while the server is still being asked for it, or waits for the connection.
    if (list.isFetching || list.isPaused) return answer(false, null);
    if (list.error) {
      return { loaded: false, agentRef: null, error: list.error, action: "load your organizations", retry: () => void list.refetch() };
    }
  }
  if (!companyId) return answer(!loading, null);
  // The restored agent or its URL can have changed since the last visit.
  if (preference.isFetching || (agentId && roster.isFetching)) return answer(false, null);
  if (preference.data && !agentId) return answer(true, null);
  if (preference.data && roster.data) {
    const agent = roster.data.find((item) => item.id === agentId && item.status !== "terminated");
    return answer(true, agent ? agentRouteRef(agent) : null);
  }
  return { loaded: false, agentRef: null, error: preference.error ?? roster.error, action: "load your main agent", retry };
}

/**
 * With the short menus, what the home decision needs to know about the person's own main
 * agent in one company; `undefined` with the switch off. Without a query client there is nothing to ask.
 */
export function useOwnAgentHome(companyId: string | null | undefined, wanted: boolean): Answer | undefined {
  const client = useContext(QueryClientContext);
  // A component keeps its provider for its whole life, so the order of hooks does not change.
  return client ? useAnswer(companyId, wanted) : undefined;
}
