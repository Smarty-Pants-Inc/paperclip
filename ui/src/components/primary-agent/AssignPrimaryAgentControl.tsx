import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { UserRoundCheck } from "lucide-react";
import type { Agent } from "@paperclipai/shared";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { QueryView } from "@/components/QueryView";
import { NativeSelect } from "@/components/ui/select";
import { Skeleton } from "@/components/ui/skeleton";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { accessApi } from "@/api/access";
import { primaryAgentApi } from "@/api/primaryAgent";
import { useToastActions } from "@/context/ToastContext";
import { queryKeys } from "@/lib/queryKeys";

const LABEL = "Make this someone's main agent";

/**
 * For instance admins only: make this agent a named person's main agent. A person can choose only an agent they
 * created, and only while they have none; after that an admin sets it. The server decides and says why when it refuses.
 */
/** Two people can share a display name: the option also carries what is unique, their email, or their id without one. */
function personLabel(entry: { principalId: string; user: { name: string | null; email: string | null } | null }) {
  const name = entry.user?.name?.trim();
  const unique = entry.user?.email?.trim() || entry.principalId;
  return name && name !== unique ? `${name} (${unique})` : unique;
}

export function AssignPrimaryAgentControl({ agent, enabled = true }: { agent: Agent; enabled?: boolean }) {
  const [open, setOpen] = useState(false);
  const [userId, setUserId] = useState("");
  const [error, setError] = useState<string | null>(null);
  const queryClient = useQueryClient();
  const { pushToast } = useToastActions();
  const access = useQuery({
    queryKey: queryKeys.access.currentBoardAccess,
    queryFn: () => accessApi.getCurrentBoardAccess(),
    enabled,
  });
  const mayAssign = enabled && (access.data?.isInstanceAdmin === true || access.data?.source === "local_implicit");
  const people = useQuery({
    queryKey: ["primary-agent", agent.companyId, "assign-people"] as const,
    queryFn: () => accessApi.listUserDirectory(agent.companyId),
    enabled: mayAssign && open,
  });
  const assign = useMutation({
    mutationFn: () => primaryAgentApi.setForPerson(agent.companyId, userId, { primaryAgentId: agent.id }),
    onSuccess: () => {
      const person = people.data?.users.find(entry => entry.principalId === userId)?.user;
      pushToast({ title: "Main agent set", body: `${agent.name} is now ${person?.name ?? person?.email ?? "their"}'s main agent.`, tone: "success" });
      void queryClient.invalidateQueries({ queryKey: ["primary-agent"] });
      setOpen(false);
      setUserId("");
    },
    onError: (failure) => setError(failure instanceof Error ? failure.message : "Could not set the main agent."),
  });
  if (!mayAssign || agent.status === "terminated" || agent.status === "pending_approval") return null;
  return <>
    <Tooltip>
      <TooltipTrigger asChild>
        <Button type="button" variant="ghost" size="icon-sm" aria-label={LABEL}
          className="text-muted-foreground" onClick={() => { setError(null); setOpen(true); }}>
          <UserRoundCheck aria-hidden="true" className="size-5" />
        </Button>
      </TooltipTrigger>
      <TooltipContent>{LABEL}</TooltipContent>
    </Tooltip>
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{LABEL}</DialogTitle>
          <DialogDescription className="break-words">
            Choose the person who will use {agent.name} as their main agent. It replaces the one they have now.
          </DialogDescription>
        </DialogHeader>
        <QueryView query={people} size="inline" action="load the company's people" loading={<Skeleton className="h-9 w-full" />}>
          {(directory) => (
            <label className="flex flex-col gap-1.5 text-sm font-medium">
              Person
              <NativeSelect value={userId} onChange={(event) => { setUserId(event.target.value); setError(null); }} aria-label="Person">
                <option value="">Choose a person</option>
                {directory.users.filter(entry => entry.user).map(entry => (
                  <option key={entry.principalId} value={entry.principalId}>{personLabel(entry)}</option>
                ))}
              </NativeSelect>
            </label>
          )}
        </QueryView>
        {error ? <p role="alert" className="text-sm text-destructive">{error}</p> : null}
        <DialogFooter className="flex-row justify-between sm:justify-between">
          <Button type="button" variant="ghost" onClick={() => setOpen(false)}>Cancel</Button>
          <Button type="button" disabled={!userId || assign.isPending} onClick={() => { setError(null); assign.mutate(); }}>Make main agent</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  </>;
}
