import { useEffect, useMemo, useState } from "react";
import { keepPreviousData, useInfiniteQuery, useQuery } from "@tanstack/react-query";
import type { Smart } from "@paperclipai/shared";
import { FileText, Plus } from "lucide-react";
import { smartsApi } from "@/api/smarts";
import { EmptyState } from "@/components/EmptyState";
import { EntityRow } from "@/components/EntityRow";
import { NavigationPinButton, type PinControls } from "@/components/NavigationPinButton";
import { NewSmartDialog } from "@/components/NewSmartDialog";
import { PageSkeleton } from "@/components/PageSkeleton";
import { QueryErrorState, useQueryView } from "@/components/QueryView";
import { ToolbarSearch } from "@/components/ToolbarSearch";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";
import { useBreadcrumbs } from "@/context/BreadcrumbContext";
import { useCompany } from "@/context/CompanyContext";
import { useCoordinatorWorkspaceEnabled } from "@/hooks/useCoordinatorWorkspaceEnabled";
import { usePageContentReady } from "@/hooks/usePageContentReady";
import { usePinnedNavigation } from "@/hooks/usePinnedNavigation";
import { useRecheckSwitch } from "@/hooks/useSmartsEnabled";
import { documentPinKey, pinnedDocumentIds } from "@/lib/navigation-pin-keys";
import { queryKeys } from "@/lib/queryKeys";
import { useNavigate, useSearchParams } from "@/lib/router";
import { timeAgo } from "@/lib/timeAgo";

const SEARCH_DEBOUNCE_MS = 250;

function smartPlace(smart: Smart) {
  return [smart.project?.name, smart.task && `${smart.task.identifier} ${smart.task.title}`].filter(Boolean).join(" · ")
    || "Whole organization";
}

function SmartRows({ label, smarts, companyId, pins }: { label: string; smarts: readonly Smart[]; companyId: string; pins: PinControls }) {
  if (smarts.length === 0) return null;
  return (
    <section aria-label={label} className="space-y-2">
      <h2 className="text-sm font-medium">{label}</h2>
      <Card className="block divide-y divide-border overflow-hidden py-0">
        {smarts.map(smart => (
          <div key={smart.id} className="flex items-center">
            <EntityRow
              className="min-h-14 min-w-0 flex-1 border-b-0"
              leading={<FileText className="size-4 text-muted-foreground" aria-hidden />}
              title={smart.title}
              subtitle={smartPlace(smart)}
              to={`/smarts/${smart.id}`}
              trailing={<time dateTime={smart.updatedAt} title={new Date(smart.updatedAt).toLocaleString()}
                className="text-xs tabular-nums text-muted-foreground">{timeAgo(smart.updatedAt)}</time>}
            />
            {pins.canPin && <NavigationPinButton pinKey={documentPinKey(companyId, smart.id)} label={smart.title} pins={pins}
              className="mr-3 size-6 shrink-0 hover:bg-accent pointer-coarse:size-11" />}
          </div>
        ))}
      </Card>
    </section>
  );
}

export function Smarts() {
  const { selectedCompanyId: companyId } = useCompany();
  return companyId ? <SmartsList key={companyId} companyId={companyId} /> : <EmptyState message="Select an organization to see its Smarts." />;
}

function SmartsList({ companyId }: { companyId: string }) {
  const { setBreadcrumbs } = useBreadcrumbs();
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();
  const query = searchParams.get("q")?.trim() ?? "";
  const [draft, setDraft] = useState(query);
  const [creating, setCreating] = useState(false);
  const workspace = useCoordinatorWorkspaceEnabled();
  const pins = usePinnedNavigation(workspace.enabled && workspace.loaded ? workspace.userId : null);
  const pinnedIds = useMemo(() => pinnedDocumentIds(companyId, pins.pins), [companyId, pins.pins]);

  useEffect(() => { setBreadcrumbs([{ label: "Smarts" }]); }, [setBreadcrumbs]);
  // Follow back and forward, but leave what is being typed alone.
  useEffect(() => { setDraft(current => current.trim() === query ? current : query); }, [query]);
  useEffect(() => {
    const next = draft.trim();
    if (next === query) return;
    const timer = window.setTimeout(() => setSearchParams(next ? { q: next } : {}, { replace: true }), SEARCH_DEBOUNCE_MS);
    return () => window.clearTimeout(timer);
  }, [draft, query, setSearchParams]);

  const list = useInfiniteQuery({
    queryKey: queryKeys.smarts.list(companyId, query),
    queryFn: ({ pageParam, signal }) => smartsApi.list(companyId, { q: query, cursor: pageParam }, { signal }),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: page => page.nextCursor ?? undefined,
    placeholderData: keepPreviousData,
  });
  // The server gives only those the person may still open. The others keep their pin and show nowhere.
  const pinned = useQuery({
    queryKey: queryKeys.smarts.pinned(companyId, pinnedIds, query),
    queryFn: ({ signal }) => smartsApi.named(companyId, pinnedIds, { q: query }, { signal }),
    enabled: pinnedIds.length > 0,
    placeholderData: keepPreviousData,
  });
  useRecheckSwitch(list.error ?? pinned.error);
  const view = useQueryView(list);
  const pinsSettled = pinnedIds.length === 0 || !pinned.isLoading;
  const loading = list.isLoading || view.kind === "reconnecting" || !pinsSettled;
  usePageContentReady(!loading);

  const pinnedSmarts = useMemo(() => {
    const byId = new Map(pinned.data?.map(smart => [smart.id, smart]));
    return pinnedIds.flatMap(id => byId.get(id) ?? []);
  }, [pinned.data, pinnedIds]);
  const others = useMemo(() => {
    const above = new Set(pinnedSmarts.map(smart => smart.id));
    return list.data?.pages.flatMap(page => page.smarts).filter(smart => !above.has(smart.id)) ?? [];
  }, [list.data, pinnedSmarts]);
  const none = pinnedSmarts.length === 0 && others.length === 0;

  return (
    <div className="space-y-4">
      <div data-canonical-toolbar="smarts" role="toolbar" aria-label="Smarts controls" className="flex flex-wrap items-center gap-4">
        <ToolbarSearch query={draft} onQueryChange={setDraft} label="Search Smarts" placeholder="Search Smarts…" maxLength={160} />
        <div className="design-toolbar-actions">
          <Button size="sm" variant="outline" data-toolbar-primary onClick={() => setCreating(true)}>
            <Plus className="mr-1 size-4" aria-hidden />New
          </Button>
        </div>
      </div>
      {pins.error && <p role="alert" className="text-sm text-destructive">{pins.error}</p>}
      {pinned.error && <p role="alert" className="text-sm text-destructive">Couldn’t load your pinned Smarts. Reload to try again.</p>}
      {loading ? <PageSkeleton variant="list" />
        : view.kind === "error" ? <QueryErrorState size="page" error={view.error} action="load Smarts" onRetry={view.retry} retrying={view.isFetching} />
          : <div className="space-y-6">
            <SmartRows label="Pinned" smarts={pinnedSmarts} companyId={companyId} pins={pins} />
            <SmartRows label={query ? "Found" : "Newest"} smarts={others} companyId={companyId} pins={pins} />
            {none && (query
              ? <p className="text-sm text-muted-foreground">No Smarts match your search.</p>
              : <EmptyState message="No Smarts yet." action="New Smart" onAction={() => setCreating(true)} />)}
            {list.hasNextPage && <Button variant="outline" size="sm" disabled={list.isFetchingNextPage} onClick={() => void list.fetchNextPage()}>
              {list.isFetchingNextPage ? "Loading…" : "Show more"}
            </Button>}
          </div>}
      {creating && <NewSmartDialog companyId={companyId} onClose={() => setCreating(false)}
        onCreated={smart => { setCreating(false); navigate(`/smarts/${smart.id}`); }} />}
    </div>
  );
}
