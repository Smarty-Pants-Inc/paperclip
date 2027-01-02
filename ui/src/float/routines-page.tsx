import { useEffect, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { RoutineListItem } from "@paperclipai/shared";
import { Plus, Repeat } from "lucide-react";
import { describeError } from "@/api/errors";
import { routinesApi } from "@/api/routines";
import { QueryErrorState, useQueryView } from "@/components/QueryView";
import { RoutineCreateDialog } from "@/components/routine-page/RoutineCreateDialog";
import { routineListQueryOptions } from "@/components/routine-page/routine-query-options";
import { routinePath } from "@/components/routine-page/routine-routes";
import { routineAutomationState } from "@/components/routine-page/routine-summary";
import { useBreadcrumbs } from "@/context/BreadcrumbContext";
import { useCompany } from "@/context/CompanyContext";
import { useToastActions } from "@/context/ToastContext";
import { usePageContentReady } from "@/hooks/usePageContentReady";
import { companyAgentsQuery } from "@/lib/company-agents-query";
import { queryKeys } from "@/lib/queryKeys";
import { Navigate, useSearchParams } from "@/lib/router";
import { auditSectionHref } from "@/pages/audit/audit-navigation";
import { Empty, FloatButton, Group, Heading, Loading, Page, PageTitle } from "./parts";
import { useLinkedRoutines } from "./routine-link";
import { RoutineRow, type RowState } from "./routine-row";
import { shortWhen, startedBy, startsInWords } from "./routine-starts";

/** Routines in Float: one list of what the server's list already sends. */
export function FloatRoutines() {
  const { selectedCompanyId } = useCompany();
  const [searchParams] = useSearchParams();
  // The old address of the recent runs still leads to them.
  if (searchParams.get("tab") === "runs") return <Navigate to={auditSectionHref("runs", {})} replace />;
  if (!selectedCompanyId) return <Empty picture={<Repeat aria-hidden />} title="Select an organization to view routines." />;
  return <RoutineList key={selectedCompanyId} companyId={selectedCompanyId} />;
}

function rowState(routine: RoutineListItem): RowState | undefined {
  if (routine.status === "archived") return { text: "Archived", tone: "quiet" };
  if (!routine.assigneeAgentId) return { text: "No agent", tone: "waiting" };
  if (routine.lastRun?.status === "failed") return { text: "Last run failed", tone: "problem" };
  return undefined;
}

function RoutineList({ companyId }: { companyId: string }) {
  const queryClient = useQueryClient();
  const { pushToast } = useToastActions();
  const { setBreadcrumbs } = useBreadcrumbs();
  const [creating, setCreating] = useState(false);
  const [showArchived, setShowArchived] = useState(false);
  const [openKey, setOpenKey] = useState<string | null>(null);
  useEffect(() => setBreadcrumbs([{ label: "Routines" }]), [setBreadcrumbs]);

  const query = useQuery(routineListQueryOptions(companyId, { view: "list" }));
  const view = useQueryView(query);
  const { data: agents } = useQuery(companyAgentsQuery(companyId));
  const linked = useLinkedRoutines(companyId, agents ?? []);
  const loading = query.isPending || view.kind === "loading" || view.kind === "reconnecting" || Boolean(linked.search?.isLoading);
  const failed = view.kind === "error" ? view : null;
  usePageContentReady(!loading, null, { enabled: true });

  const setStatus = useMutation({
    mutationFn: ({ id, status }: { id: string; status: string }) => routinesApi.update(id, { status }),
    onSuccess: (_saved, { id }) => Promise.all([
      queryClient.invalidateQueries({ queryKey: queryKeys.routines.list(companyId) }),
      queryClient.invalidateQueries({ queryKey: queryKeys.routines.detail(id) }),
    ]),
    onError: (error) => pushToast({ title: "Couldn’t change the routine", body: describeError(error, { action: "change the routine" }).body, tone: "error" }),
  });

  const agentName = new Map((agents ?? []).map((agent) => [agent.id, agent.name]));
  const all = linked.pick(query.data ?? []);
  // What an address asks for stands in one list, archived routines too.
  const current = linked.narrowed ? all : all.filter((routine) => routine.status !== "archived");
  const archived = linked.narrowed ? [] : all.filter((routine) => routine.status === "archived");
  const builtIn = current.filter((routine) => routine.originKind === "built_in_agent_bundle");
  const own = current.filter((routine) => routine.originKind !== "built_in_agent_bundle");
  const onCount = current.filter((routine) => routineAutomationState(routine) === "active").length;
  const newButton = (
    <FloatButton kind="main" onClick={() => setCreating(true)}><Plus size={16} aria-hidden />New routine</FloatButton>
  );

  const flip = (routine: RoutineListItem, on: boolean) => {
    if (!on && !routine.assigneeAgentId) {
      pushToast({ title: "Default agent required", body: "Set a default agent before turning this routine on.", tone: "warn" });
      return;
    }
    setStatus.mutate({ id: routine.id, status: on ? "paused" : "active" });
  };

  const rows = (routines: RoutineListItem[]) => (
    <Group>
      {routines.map((routine) => {
        const on = routine.status === "active";
        const agent = routine.assigneeAgentId ? agentName.get(routine.assigneeAgentId) : undefined;
        const managed = routine.managedByPlugin ? `Managed by ${routine.managedByPlugin.pluginDisplayName}` : undefined;
        return (
          <RoutineRow
            key={routine.id}
            title={routine.title}
            agent={[agent, managed].filter(Boolean).join(" · ") || undefined}
            starts={startedBy(routine.triggers)}
            startsWords={startsInWords(routine.triggers)}
            state={rowState(routine)}
            lastRun={routine.lastRun ? `Last run ${shortWhen(routine.lastRun.triggeredAt)}` : "Not run yet"}
            off={!on}
            toggle={{
              on,
              disabled: routine.status === "archived" || (setStatus.isPending && setStatus.variables?.id === routine.id),
              onFlip: () => flip(routine, on),
            }}
            to={routinePath(routine.id)}
            open={openKey === routine.id}
            onOpenChange={(open) => setOpenKey(open ? routine.id : null)}
          />
        );
      })}
    </Group>
  );

  return (
    <div className="fl-routines"><Page>
      <PageTitle
        title="Routines"
        note={loading || linked.narrowed || !current.length ? undefined : `${onCount} of ${current.length} ${current.length === 1 ? "is" : "are"} on`}
        aside={newButton}
      />
      {linked.line}
      {failed ? (
        <QueryErrorState error={failed.error} action="load routines" onRetry={failed.retry} retrying={failed.isFetching} />
      ) : null}
      {linked.search?.isError ? (
        <QueryErrorState error={linked.search.error} action="search routines" onRetry={() => void linked.search?.refetch()} retrying={linked.search.isFetching} />
      ) : null}
      {loading ? <Loading rows={5} label="Loading routines" /> : null}
      {!loading && query.data && !linked.search?.isError && !current.length ? (
        linked.narrowed ? (
          <Empty picture={<Repeat size={28} aria-hidden />} title="No routine matches">Nothing fits what this address asks for.</Empty>
        ) : (
          <Empty picture={<Repeat size={28} aria-hidden />} title="No active routines">
            A routine is work that starts on its own, at a time or on an event.
          </Empty>
        )
      ) : null}
      {own.length ? rows(own) : null}
      {builtIn.length ? <><Heading count={builtIn.length}>Built in</Heading>{rows(builtIn)}</> : null}
      {archived.length ? (
        <>
          <div className="fl-routines-archived">
            <FloatButton aria-expanded={showArchived} onClick={() => setShowArchived((value) => !value)}>
              {showArchived ? "Hide archived" : `Show archived (${archived.length})`}
            </FloatButton>
          </div>
          {showArchived ? rows(archived) : null}
        </>
      ) : null}
      <RoutineCreateDialog companyId={companyId} open={creating} onOpenChange={setCreating} folderId={linked.newFolderId} />
    </Page></div>
  );
}
