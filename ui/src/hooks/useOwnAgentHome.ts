import { useContext, useMemo } from "react";
import { QueryClientContext, useQuery, type QueryClient } from "@tanstack/react-query";
import { agentsApi } from "@/api/agents";
import { useAccountSessionQuery, useCompanyListQuery } from "@/api/companies-query";
import { primaryAgentApi } from "@/api/primaryAgent";
import { useCompany } from "@/context/CompanyContext";
import { bindAccount } from "@/lib/account-scope";
import type { OwnAgentHome } from "@/lib/company-home";
import { queryKeys } from "@/lib/queryKeys";
import { useLocation, useParams } from "@/lib/router";
import { agentRouteRef } from "@/lib/utils";
import { useShortMenus } from "./useShortMenus";

/** `action` names what could not be read, for the error page. */
type Answer = OwnAgentHome & { error: unknown; action?: string; retry: () => void };

let questions = 0;

/**
 * Asks the server for the person's main agent and its address, with requests of its own: one that is
 * already under way was sent earlier, so its answer can be older than a change made since then.
 */
async function askForOwnAgent(client: QueryClient, companyId: string, userId: string, signal: AbortSignal) {
  const account = bindAccount(client);
  const options = { fresh: true, signal };
  const [preference, firstRoster] = await Promise.all([primaryAgentApi.get(companyId, options), agentsApi.list(companyId, options)]);
  const id = preference.primaryAgentId;
  const find = (roster: typeof firstRoster) => roster.find((agent) => agent.id === id);
  // The list can be a moment older than an agent that was only just made.
  const roster = id && !find(firstRoster) ? await agentsApi.list(companyId, options) : firstRoster;
  if (account.isCurrentAccount()) {
    // The sidebar and the chat read these. An older request still under way must not put its answer over them.
    const share = async (queryKey: readonly unknown[], data: unknown) => {
      await client.cancelQueries({ queryKey, exact: true });
      if (account.isCurrentAccount()) client.setQueryData(queryKey, data);
    };
    await Promise.all([share(queryKeys.primaryAgent.mine(companyId, userId), preference), share(queryKeys.agents.list(companyId), roster)]);
  }
  const agent = id ? find(roster) : undefined;
  return { agentRef: agent && agent.status !== "terminated" ? agentRouteRef(agent) : null };
}

function useAnswer(client: QueryClient, companyIdGiven: string | null | undefined, wanted: boolean): Answer | undefined {
  const { short } = useShortMenus();
  const { selectedCompanyId, loading } = useCompany();
  const { companyPrefix } = useParams<{ companyPrefix?: string }>();
  const { key: visit } = useLocation();
  const session = useAccountSessionQuery();
  // The company of the page's address comes first: the selected one follows it a moment later.
  const prefix = companyIdGiven === undefined ? companyPrefix?.toUpperCase() : undefined;
  const list = useCompanyListQuery({ enabled: short && wanted && !!prefix, retry: 1 });
  const companyId = companyIdGiven !== undefined ? companyIdGiven
    : prefix
      ? list.data?.companies.find((company) => company.issuePrefix.toUpperCase() === prefix)?.id ?? null
      : selectedCompanyId;
  const asked = short && wanted ? companyId : null;
  const userId = session.data?.user?.id ?? session.data?.session?.userId ?? "local-board";
  // Each arrival is a new question. Another tab, another browser or an administrator can have changed
  // the main agent a moment ago, and nothing tells this page while another company is open.
  const question = useMemo(() => ++questions, [asked, userId, visit]);
  const home = useQuery({
    queryKey: queryKeys.primaryAgent.home(asked ?? "__none__", userId, question),
    queryFn: ({ signal }) => askForOwnAgent(client, asked!, userId, signal),
    enabled: !!asked && session.isSuccess,
    staleTime: Infinity,
    gcTime: 0,
  });
  if (!short || !wanted) return undefined;
  const retry = () => void (session.isError ? session.refetch() : home.refetch()); // query-error-ok: retry dispatch targets the failed read
  const answer = (loaded: boolean, agentRef: string | null) => ({ loaded, agentRef, error: null, retry });
  if (prefix && !companyId) {
    // The list this browser saved can be older than the company in the address, so nothing is
    // decided while the server is still being asked for it, or waits for the connection.
    if (list.isFetching || list.isPaused) return answer(false, null);
    if (list.error) {
      return { loaded: false, agentRef: null, error: list.error, action: "load your organizations", retry: () => void list.refetch() };
    }
  }
  if (!asked) return answer(!loading, null);
  if (home.data && !home.isFetching) return answer(true, home.data.agentRef);
  const error = home.isFetching ? null : session.error ?? home.error;
  return error ? { loaded: false, agentRef: null, error, action: "load your main agent", retry } : answer(false, null);
}

/**
 * With the short menus, what the home decision needs to know about the person's own main
 * agent in one company; `undefined` with the switch off. Without a query client there is nothing to ask.
 */
export function useOwnAgentHome(companyId: string | null | undefined, wanted: boolean): Answer | undefined {
  const client = useContext(QueryClientContext);
  // A component keeps its provider for its whole life, so the order of hooks does not change.
  return client ? useAnswer(client, companyId, wanted) : undefined;
}
