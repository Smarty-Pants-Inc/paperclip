import { useContext, useMemo } from "react";
import type { Agent, PrimaryAgentPreference } from "@paperclipai/shared";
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

/** How often one question is asked before the page offers Retry, in a company where something changes all the time. */
const MOST_ROUNDS = 5;
let questions = 0;

function addressOf(roster: readonly Agent[], id: string | null) {
  const agent = roster.find((item) => item.id === id);
  return agent && agent.status !== "terminated" ? agentRouteRef(agent) : null;
}

/**
 * Asks the server for the person's main agent and its address, with requests of its own: one that is
 * already under way was sent earlier, so its answer can be older than a change made since then.
 * If news of either arrives meanwhile, both are asked again. An answer known to be old opens nothing.
 */
async function askForOwnAgent(client: QueryClient, companyId: string, userId: string, question: number, signal: AbortSignal) {
  const account = bindAccount(client);
  const options = { fresh: true, signal };
  const home = client.getQueryCache().find({ queryKey: queryKeys.primaryAgent.home(companyId, userId, question), exact: true });
  const mine = queryKeys.primaryAgent.mine(companyId, userId);
  const list = queryKeys.agents.list(companyId);
  const known = () => ({
    mine: client.getQueryState<PrimaryAgentPreference>(mine),
    list: client.getQueryState<Agent[]>(list),
  });
  let missing: string | null = null;
  for (let round = 0; round < MOST_ROUNDS; round += 1) {
    home?.setState({ isInvalidated: false });
    const before = known();
    const roster = await agentsApi.list(companyId, options);
    const preference = await primaryAgentApi.get(companyId, options);
    const id = preference.primaryAgentId;
    if (id && missing !== id && !roster.some((agent) => agent.id === id)) {
      // Made after the list was read. An agent the next list lacks as well has no address.
      missing = id;
      continue;
    }
    const agentRef = addressOf(roster, id);
    // A live event marks this question. A change made on this page, or a later answer, is in the shared cache.
    const outdated = () => {
      const now = known();
      return !!home?.state.isInvalidated
        || (now.mine?.dataUpdatedAt !== before.mine?.dataUpdatedAt && !!now.mine?.data && now.mine.data.primaryAgentId !== id)
        || (now.list?.dataUpdatedAt !== before.list?.dataUpdatedAt && !!now.list?.data && addressOf(now.list.data, id) !== agentRef);
    };
    if (outdated()) continue;
    if (account.isCurrentAccount()) {
      // The sidebar and the chat read these. An older request still under way must not put its answer over them.
      await Promise.all([mine, list].map((queryKey) => client.cancelQueries({ queryKey, exact: true })));
      if (outdated()) continue;
      if (account.isCurrentAccount()) {
        client.setQueryData(mine, preference);
        client.setQueryData(list, roster);
      }
    }
    return { agentRef };
  }
  throw new Error("The main agent or the list of agents changed each time they were read.");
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
    queryFn: ({ signal }) => askForOwnAgent(client, asked!, userId, question, signal),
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
