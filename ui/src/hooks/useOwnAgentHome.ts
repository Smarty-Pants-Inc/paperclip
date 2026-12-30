import { useContext } from "react";
import { QueryClientContext, useQuery } from "@tanstack/react-query";
import { useCompany } from "@/context/CompanyContext";
import { companyAgentsQuery } from "@/lib/company-agents-query";
import type { OwnAgentHome } from "@/lib/company-home";
import { useParams } from "@/lib/router";
import { agentRouteRef } from "@/lib/utils";
import { usePrimaryAgent } from "./usePrimaryAgent";
import { useShortNavigation } from "./useShortNavigation";

type Answer = OwnAgentHome & { error: unknown; retry: () => void };

function useAnswer(companyIdGiven: string | null | undefined, wanted: boolean): Answer | undefined {
  const short = useShortNavigation();
  const { companies, selectedCompanyId, loading } = useCompany();
  const { companyPrefix } = useParams<{ companyPrefix?: string }>();
  // The company of the page's address comes first: the selected one follows it a moment later.
  const companyId = companyIdGiven !== undefined ? companyIdGiven
    : companyPrefix
      ? companies.find((company) => company.issuePrefix.toUpperCase() === companyPrefix.toUpperCase())?.id ?? null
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
  if (!companyId) return answer(!loading, null);
  // The restored agent or its URL can have changed since the last visit.
  if (preference.isFetching || (agentId && roster.isFetching)) return answer(false, null);
  if (preference.data && !agentId) return answer(true, null);
  if (preference.data && roster.data) {
    const agent = roster.data.find((item) => item.id === agentId && item.status !== "terminated");
    return answer(true, agent ? agentRouteRef(agent) : null);
  }
  return { loaded: false, agentRef: null, error: preference.error ?? roster.error, retry };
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
