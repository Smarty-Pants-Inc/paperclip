import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { toolsApi } from "@/api/tools";
import { Button } from "@/components/ui/button";
import { queryKeys } from "@/lib/queryKeys";
import { installPayload, installStateFrom, isAgentInstalled } from "@/lib/tool-installs";

interface Assignment {
  companyId: string;
  agentId: string;
  agentName: string;
}

function MissingApp({ companyId, agentId, agentName, connectionId, appName, canInstall }: Assignment & {
  canInstall: boolean;
  connectionId: string;
  appName: string;
}) {
  const client = useQueryClient();
  const give = useMutation({
    // The existing install step replaces the target list. Serialize additions
    // for the same app and read its current targets at the time of the click.
    scope: { id: `install:${connectionId}` },
    mutationFn: async () => {
      const { installs } = await toolsApi.getConnectionInstalls(connectionId, { fresh: true });
      const state = installStateFrom(installs);
      if (isAgentInstalled(state, agentId)) return;
      state.agentIds.add(agentId);
      await toolsApi.putConnectionInstalls(connectionId, installPayload(companyId, state));
    },
    onSuccess: () => Promise.all([
      client.invalidateQueries({ queryKey: queryKeys.tools.profiles(companyId) }),
      client.invalidateQueries({ queryKey: queryKeys.tools.connections(companyId) }),
      client.invalidateQueries({ queryKey: queryKeys.tools.connectionInstalls(connectionId) }),
      client.invalidateQueries({ queryKey: queryKeys.tools.testAgentAccessesForConnection(connectionId) }),
    ]),
  });

  return (
    <div className="space-y-2 rounded-lg border border-border p-3 text-sm [overflow-wrap:anywhere]">
      <p>{agentName} can't use these tools yet: {appName} isn't given to this agent.</p>
      {canInstall ? (
        <>
          <Button type="button" size="sm" variant="outline" className="h-auto max-w-full whitespace-normal"
            disabled={give.isPending} onClick={() => give.mutate()}>
            Give {appName} to {agentName}
          </Button>
          <p className="text-xs text-muted-foreground">This gives the app separately. Removing this profile won't remove the app.</p>
        </>
      ) : null}
      {give.isError ? <p role="alert">Couldn't give {appName} to {agentName}. {give.error.message}</p> : null}
    </div>
  );
}

export function ProfileAppAccess({ companyId, profileId, agentId, agentName, connections }: Assignment & {
  profileId: string;
  connections: Map<string, string>;
}) {
  const check = useQuery({
    queryKey: [...queryKeys.tools.effectiveProfilesForAgent(companyId, agentId), "missingInstalls", profileId],
    queryFn: ({ signal }) => toolsApi.getMissingProfileInstalls(companyId, agentId, profileId, { signal }),
    staleTime: 0,
    retry: false,
  });
  if (check.isError) return <p role="alert">Couldn't check which apps {agentName} has.</p>;
  if (!check.data?.missingInstalls) return <p className="text-sm text-muted-foreground">Checking apps for {agentName}…</p>;
  return check.data.missingInstalls.map(({ connectionId: id, canInstall }) => (
    <MissingApp key={id} companyId={companyId} agentId={agentId} agentName={agentName}
      connectionId={id} canInstall={canInstall} appName={connections.get(id) ?? "This app"} />
  ));
}
