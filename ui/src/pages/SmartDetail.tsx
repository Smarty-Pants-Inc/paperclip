import { useEffect, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "@/api/client";
import { smartsApi } from "@/api/smarts";
import { EmptyState } from "@/components/EmptyState";
import { NavigationPinButton } from "@/components/NavigationPinButton";
import { Button } from "@/components/ui/button";
import { PageSkeleton } from "@/components/PageSkeleton";
import { QueryErrorState, useQueryView } from "@/components/QueryView";
import { TaskDocumentPanel } from "@/components/task-side-panel/TaskDocumentPanel";
import { useBreadcrumbs } from "@/context/BreadcrumbContext";
import { useCompany } from "@/context/CompanyContext";
import { useSidebar } from "@/context/SidebarContext";
import { SmartOnPage } from "@/features/smarts";
import { useCoordinatorWorkspaceEnabled } from "@/hooks/useCoordinatorWorkspaceEnabled";
import { usePinnedNavigation } from "@/hooks/usePinnedNavigation";
import { saysSmartsOff, useRecheckSwitch } from "@/hooks/useSmartsEnabled";
import { createIssueDetailPath } from "@/lib/issueDetailBreadcrumb";
import { documentPinKey } from "@/lib/navigation-pin-keys";
import { queryKeys } from "@/lib/queryKeys";
import { cn } from "@/lib/utils";
import { Link, useNavigate, useParams } from "@/lib/router";

/** One Smart at its own address. The address is the document's id, so a new title doesn't change it. */
export function SmartDetail() {
  const { documentId = "" } = useParams<{ documentId: string }>();
  const { selectedCompanyId: companyId } = useCompany();
  const { setBreadcrumbs } = useBreadcrumbs();
  const navigate = useNavigate();
  const { isMobile } = useSidebar();
  // The editor hears of a new title before the list does.
  const [typed, setTyped] = useState<{ id: string; title: string } | null>(null);
  const workspace = useCoordinatorWorkspaceEnabled();
  const pins = usePinnedNavigation(workspace.enabled && workspace.loaded ? workspace.userId : null);
  const query = useQuery({
    queryKey: queryKeys.smarts.detail(companyId ?? "", documentId),
    queryFn: async ({ signal }) => {
      try {
        return await smartsApi.get(companyId!, documentId, { signal });
      } catch (error) {
        if (error instanceof ApiError && error.status === 404 && !saysSmartsOff(error)) return null;
        throw error;
      }
    },
    enabled: !!companyId,
  });
  useRecheckSwitch(query.error);
  const client = useQueryClient();
  const view = useQueryView(query);
  const smart = query.data;
  const title = (typed?.id === smart?.id && typed?.title) || smart?.title;
  useEffect(() => {
    setBreadcrumbs([{ label: "Smarts", href: "/smarts" }, { label: title ?? "Smart" }]);
  }, [setBreadcrumbs, title]);

  if (!companyId) return <EmptyState message="Select an organization to see its Smarts." />;
  if (view.kind === "error") {
    return <QueryErrorState size="page" error={view.error} action="load this Smart" onRetry={view.retry} retrying={view.isFetching} />;
  }
  if (smart === undefined) return <PageSkeleton variant="detail" />;
  if (smart === null) {
    return (
      <div className="flex flex-col items-center">
        <EmptyState title="This Smart isn’t here" message="It was deleted, or you may not open it." />
        <Button asChild><Link to="/smarts">All Smarts</Link></Button>
      </div>
    );
  }
  // Back to where the person came from, with what they had searched for; from a link there is no such place.
  const leave = () => (window.history.state?.idx > 0 ? navigate(-1) : navigate("/smarts"));
  return (
    <div data-smart-page={smart.living || undefined} className={smart.living ? "flex h-full min-h-0 w-full flex-col" : "mx-auto w-full max-w-3xl space-y-4"}>
      <div className={cn("flex items-center gap-2 text-sm text-muted-foreground", smart.living && "-mt-(--main-content-gutter) min-h-12")}>
        <span className="min-w-0 flex-1 truncate">
          {smart.project?.name}
          {smart.project && smart.task ? " · " : null}
          {smart.task && <Link to={createIssueDetailPath(smart.task.identifier)} className="underline-offset-4 hover:text-foreground hover:underline">
            {smart.task.identifier} {smart.task.title}
          </Link>}
          {!smart.project && !smart.task ? "Whole organization" : null}
        </span>
        {pins.canPin && <NavigationPinButton pinKey={documentPinKey(companyId, smart.id)} label={title ?? smart.title} pins={pins}
          className="size-8 shrink-0 hover:bg-accent pointer-coarse:size-11" />}
      </div>
      {pins.error && <p role="alert" className="text-sm text-destructive">{pins.error}</p>}
      {smart.living ? (
        <div className="-mx-(--main-content-gutter) -mb-(--main-content-gutter) min-h-0 flex-1 border-t">
          <SmartOnPage id={smart.id} mobile={isMobile} onClose={leave} onTitle={next => setTyped({ id: smart.id, title: next })}
            onEnded={() => void client.resetQueries({ queryKey: queryKeys.smarts.all(companyId) })} />
        </div>
      ) : <TaskDocumentPanel companyId={companyId} issueId={smart.issueId} documentKey={smart.documentKey} />}
    </div>
  );
}
