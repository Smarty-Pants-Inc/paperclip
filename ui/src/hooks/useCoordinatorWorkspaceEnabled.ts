import { useAccountBoundMutation } from "./useAccountBoundMutation";
import { useWorkspacePreferenceQuery } from "./useWorkspacePreferenceQuery";
import { useShortMenusFrom } from "./useShortMenus";
import { workspacePreferencesApi } from "@/api/workspacePreferences";
import { queryKeys } from "@/lib/queryKeys";

export function useCoordinatorWorkspaceEnabled() {
  const { contextClient, client, viewer, userId, preference } = useWorkspacePreferenceQuery();
  const preferenceLoaded = preference.isSuccess || preference.isFetched;
  const mutation = useAccountBoundMutation({
    mutationFn: async ({ companyId, enabled, owner }: { companyId: string; enabled: boolean; owner: string }) => {
      const result = await workspacePreferencesApi.update(companyId, { coordinatorWorkspaceEnabled: enabled });
      if (result.userId !== owner) throw new Error("Your account changed. Reload your workspace preference and try again.");
      return result;
    },
    onSuccess: (result) => {
      // Only a response in its original verified account may update the cache.
      client.setQueryData(queryKeys.workspacePreferences.mine(result.userId), result);
    },
  }, client);
  // Fork: with the short menus there is no classic workspace. A saved choice for it stays saved.
  const shortMenus = useShortMenusFrom(client);
  const classicWorkspaceEnabled = !shortMenus && !!userId && preference.isSuccess
    && preference.data?.userId === userId && preference.data.coordinatorWorkspaceEnabled === false;
  return {
    enabled: !!contextClient && !classicWorkspaceEnabled,
    loaded: !contextClient || (viewer.loaded && (!userId || preferenceLoaded)),
    userId,
    error: viewer.error ?? preference.error
      ?? (mutation.variables?.owner === userId ? mutation.error : null),
    isSaving: mutation.isPending && mutation.variables?.owner === userId,
    setEnabled: async (companyId: string, enabled: boolean) => {
      if (!contextClient || !userId) throw new Error("Sign in before changing your workspace.");
      return mutation.mutateAsync({ companyId, enabled, owner: userId });
    },
    retry: async () => {
      mutation.reset();
      if (viewer.error) return viewer.retry();
      if (userId) return preference.refetch();
    },
  };
}
