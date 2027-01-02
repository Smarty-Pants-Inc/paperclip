import { useQuery } from "@tanstack/react-query";
import type { Agent, RoutineListItem } from "@paperclipai/shared";
import { routineFoldersQueryOptions, routineListQueryOptions, routineUserDirectoryQueryOptions } from "@/components/routine-page/routine-query-options";
import { buildCompanyUserProfileMap } from "@/lib/company-members";
import { companyProjectsQuery } from "@/lib/company-projects-query";
import { buildRoutineFilterOptions, sortRoutines } from "@/lib/routine-list-data";
import { filterRoutines, readRoutineView, routineFilterKeys, type RoutineFilterKey } from "@/lib/routine-list-view";
import { Link, useSearchParams } from "@/lib/router";
import { FloatButton } from "./parts";

const BEFORE: Record<RoutineFilterKey, string> = { agents: "agent ", projects: "project ", responsibleUsers: "responsible ", statuses: "", origins: "" };

/**
 * An address with a filter, a search or a folder keeps showing what it asks for, read by today's own rules. Float has no
 * filters of its own, so a line says what is being shown and leads back to everything.
 */
export function useLinkedRoutines(companyId: string, agents: readonly Agent[]) {
  const [params] = useSearchParams();
  const view = readRoutineView(params);
  const query = view.query.trim();
  const folder = view.groupBy === "folder" ? params.get("folder") : null;
  const chosen = routineFilterKeys.filter((key) => view[key].length);
  const narrowed = Boolean(query) || Boolean(folder) || chosen.length > 0;
  // The list carries no instructions, so a search asks the server, as today's page does.
  const search = useQuery({ ...routineListQueryOptions(companyId, { view: "list", q: query }), enabled: Boolean(query) });
  const projects = useQuery({ ...companyProjectsQuery(companyId, { includeArchived: true }), enabled: view.projects.length > 0 });
  const members = useQuery({ ...routineUserDirectoryQueryOptions(companyId), enabled: view.responsibleUsers.length > 0 });
  const folders = useQuery({ ...routineFoldersQueryOptions(companyId), enabled: Boolean(folder) && folder !== "unfiled" });

  const names = buildRoutineFilterOptions({
    projects: projects.data ?? [], agents, userById: buildCompanyUserProfileMap(members.data?.users), routines: [],
  });
  const words = chosen.map((key) => view[key]
    .map((value) => {
      const name = names[key].find((option) => option.id === value)?.name;
      return value === "__none" ? name : `${BEFORE[key]}${name ?? "unknown"}`;
    })
    .join(" or "));
  if (folder) words.push(folder === "unfiled" ? "unfiled" : `folder ${folders.data?.folders.find((entry) => entry.id === folder)?.name ?? "unknown"}`);
  if (query) words.push(`“${query}”`);

  const linkedFolder = params.get("folder");
  return {
    narrowed,
    /** Where a new routine is filed: the folder the address names, as on today's page. */
    newFolderId: linkedFolder && linkedFolder !== "all" && linkedFolder !== "unfiled" ? linkedFolder : null,
    search: query ? search : null,
    /** The routines the address asks for, in its order. */
    pick(routines: RoutineListItem[]) {
      if (!narrowed) return sortRoutines(routines, view.sortField, view.sortDir);
      const found = (query ? search.data ?? [] : routines)
        .filter((routine) => !folder || (folder === "unfiled" ? !routine.folderId : routine.folderId === folder));
      return sortRoutines(filterRoutines(found, { ...view, query: "" }), view.sortField, view.sortDir);
    },
    line: narrowed ? (
      <div className="fl-narrowed" role="status">
        <p>Showing only {words.join(" · ")}</p>
        <FloatButton asChild><Link to="/routines">Show all</Link></FloatButton>
      </div>
    ) : null,
  };
}
