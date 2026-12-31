import { useContext } from "react";
import { QueryClient, QueryClientContext } from "@tanstack/react-query";
import type { BoardBootstrapSession, WorkspacePreference } from "@paperclipai/shared";
import { useBootstrapQuery } from "@/api/bootstrap-query";
import { useResolvedViewerId } from "./useResolvedViewerId";
import { workspacePreferencesApi } from "@/api/workspacePreferences";
import { queryKeys } from "@/lib/queryKeys";

let detachedClient: QueryClient | null = null;
const getDetachedClient = () => detachedClient ??= new QueryClient();

/** The signed-in person's workspace preference, seeded from the session's bootstrap. */
export function useWorkspacePreferenceQuery() {
  const contextClient = useContext(QueryClientContext);
  const client = contextClient ?? getDetachedClient();
  const viewer = useResolvedViewerId({ client, enabled: contextClient != null });
  const { userId } = viewer;
  const sessionState = contextClient ? client.getQueryState<BoardBootstrapSession | null>(queryKeys.auth.session) : undefined;
  const sessionBootstrap = sessionState?.status === "success" ? sessionState.data?.boardBootstrap : undefined;
  const bootstrapPreference: WorkspacePreference | undefined =
    userId &&
    sessionBootstrap?.userId === userId &&
    sessionBootstrap.workspacePreference?.userId === userId
      ? sessionBootstrap.workspacePreference
      : undefined;
  const bootstrapUpdatedAt = sessionState?.dataUpdatedAt ?? 0;
  const preference = useBootstrapQuery({
    queryKey: queryKeys.workspacePreferences.mine(userId),
    queryFn: () => workspacePreferencesApi.get(),
    enabled: contextClient != null && !!userId,
    refetchOnWindowFocus: false,
  }, contextClient && sessionBootstrap && bootstrapPreference
    ? { identity: sessionBootstrap, data: bootstrapPreference, updatedAt: bootstrapUpdatedAt }
    : undefined, client);
  return { contextClient, client, viewer, userId, preference };
}
