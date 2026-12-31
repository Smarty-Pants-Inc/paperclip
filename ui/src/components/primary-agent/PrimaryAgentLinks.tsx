import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { Agent, PrimaryAgentLinkForPerson } from "@paperclipai/shared";
import { Link } from "@/lib/router";
import { Button } from "@/components/ui/button";
import { QueryView } from "@/components/QueryView";
import { primaryAgentApi } from "@/api/primaryAgent";
import { usePrimaryAgent } from "@/hooks/usePrimaryAgent";
import { useToastActions } from "@/context/ToastContext";

const linksKey = (companyId: string) => ["primary-agent", companyId, "links", "me"] as const;

/** What the person reads for one link: never more about the other company than the label they were given. */
export function primaryAgentLinkStateText(link: PrimaryAgentLinkForPerson): string {
  if (link.state === "stopped") {
    if (link.stoppedBy === "person") return "Stopped by you";
    if (link.stoppedBy === "admin") return "Stopped by an admin";
    if (link.stoppedBy === "account_unlinked") return "Ended: accounts unlinked";
    if (link.stoppedBy === "membership_ended") return "Ended: membership";
    if (link.stoppedBy === "primary_agent_replaced") return "Ended: primary agent changed";
    return "Stopped on the other side";
  }
  if (link.state === "paused") {
    if (link.blocks.includes("company_setting_off")) return "Paused: this company's setting is off";
    if (link.blocks.includes("kill_switch_on") || link.blocks.includes("links_disabled")) return "Paused: links are stopped on this server";
    if (link.blocks.includes("member_inactive")) return "Paused: your membership here is not active";
    return "Paused on the other side";
  }
  if (link.state === "needs_reissue") return "Needs re-issue by an admin";
  if (link.state === "waiting_for_peer") return "Waiting for the other side";
  if (link.waitsForPerson) return "Waiting for you: your agents have written to each other for a while. Write in the thread to let them go on.";
  return "Open";
}

function LinkReplies({ link }: { link: PrimaryAgentLinkForPerson }) {
  const replies = link.runningWork ?? [];
  const count = replies.length;
  const restartOpensHere = link.canRestart && link.blocks.length === 1 && link.blocks[0] === "person_stopped";
  const byTask = new Map<string, number>();
  for (const { issueId } of replies) {
    if (issueId) byTask.set(issueId, (byTask.get(issueId) ?? 0) + 1);
  }
  const inThread = link.threadIssueId ? byTask.get(link.threadIssueId) : undefined;
  return (
    <>
      {count > 0 && (
        <div className="mt-1 text-xs text-muted-foreground" data-testid="primary-agent-link-running-work">
          {restartOpensHere ? (
            <span className="font-medium text-foreground">
              {count === 1 ? "1 reply is still going. If you restart now, it can be sent."
                : `${count} replies are still going. If you restart now, they can be sent.`}
            </span>
          ) : count === 1 ? "1 reply still going" : `${count} replies still going`}
          {[...byTask].map(([id, n]) => id !== link.threadIssueId && (
            <Link key={id} to={`/issues/${id}`} className="ml-2 text-primary underline">
              {n === 1 ? "Open task to stop it" : "Open task to stop them"}
            </Link>
          ))}
        </div>
      )}
      {link.threadIssueId && (
        <Link to={`/issues/${link.threadIssueId}`} className="mt-1 inline-block text-xs text-primary underline underline-offset-2"
          data-testid="primary-agent-link-thread">
          {!inThread ? "Open thread" : inThread === 1 ? "Open thread to stop it" : "Open thread to stop them"}
        </Link>
      )}
    </>
  );
}

/**
 * On a person's own primary agent's page, and only for that person: each link to their primary agent in another
 * company, its state, and Stop or Restart. Restart shows only for the person's own Stop.
 */
export function PrimaryAgentLinks({ agent }: { agent: Agent }) {
  const mine = usePrimaryAgent(agent.companyId);
  const isMine = mine.data?.primaryAgentId === agent.id;
  const queryClient = useQueryClient();
  const { pushToast } = useToastActions();
  const links = useQuery({
    queryKey: linksKey(agent.companyId),
    queryFn: () => primaryAgentApi.listMyLinks(agent.companyId),
    enabled: isMine,
    refetchInterval: query => query.state.data?.links.some(link => link.runningWork?.length) ? 3_000 : false,
  });
  const change = useMutation({
    mutationFn: ({ linkId, action }: { linkId: string; action: "stop" | "restart" }) => action === "stop"
      ? primaryAgentApi.stopMyLink(agent.companyId, linkId)
      : primaryAgentApi.restartMyLink(agent.companyId, linkId),
    onSuccess: (result) => queryClient.setQueryData(linksKey(agent.companyId), result),
    onError: (failure) => pushToast({
      title: "Could not change the link",
      body: failure instanceof Error ? failure.message : "Try again.",
      tone: "error",
    }),
  });
  if (!isMine) return null;
  if (links.isSuccess && links.data.links.length === 0) return null;
  return (
    <section aria-labelledby="primary-agent-links-heading" className="mt-6 rounded-lg border border-border p-4">
      <h2 id="primary-agent-links-heading" className="text-sm font-semibold text-foreground">
        Your primary agent in other companies
      </h2>
      <p className="mt-1 text-sm text-muted-foreground">
        Only you see this. Stop a link to end messages both ways; only you can restart what you stopped.
      </p>
      <QueryView query={links} size="inline">
        {(data) => (
          <ul className="mt-3 divide-y divide-border">
            {data.links.map((link) => (
              <li key={link.id} className="flex flex-wrap items-center gap-3 py-2" data-testid="primary-agent-link-row">
                <div className="min-w-0 flex-1">
                  <div className="truncate text-sm font-medium text-foreground">
                    {link.peerCompanyLabel ?? "Another company"}
                  </div>
                  <div className="text-sm text-muted-foreground" data-testid="primary-agent-link-state">
                    {primaryAgentLinkStateText(link)}
                  </div>
                  <LinkReplies link={link} />
                </div>
                {link.canRestart ? (
                  <Button size="sm" variant="outline" disabled={change.isPending}
                    onClick={() => change.mutate({ linkId: link.id, action: "restart" })}>
                    Restart
                  </Button>
                ) : link.canStop ? (
                  <Button size="sm" variant="destructive" disabled={change.isPending}
                    onClick={() => change.mutate({ linkId: link.id, action: "stop" })}>
                    Stop
                  </Button>
                ) : null}
              </li>
            ))}
          </ul>
        )}
      </QueryView>
    </section>
  );
}
