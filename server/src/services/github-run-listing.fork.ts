import type { Db, toolConnections } from "@paperclipai/db";
import { resolveManagedGitHubIdentitySelection } from "./git-credentials.js";
import { isGitHubAppConnection, listedGitHubAppInstallation, savedGitHubRepositories } from "./github-app-credentials.js";

type Listing = Awaited<ReturnType<typeof resolveManagedGitHubIdentitySelection>>;
type Choice = Pick<Listing, "grant" | "error">;

/** One discovery or guidance listing. Share the reads, not an authorization: a call still chooses for itself. */
export function gitHubRunListing(db: Db, run: { companyId: string; agentId?: string | null; responsibleUserId?: string | null; createdByUserId?: string | null }) {
  const installations = new Map<string, ReturnType<typeof listedGitHubAppInstallation>>();
  const installation: typeof listedGitHubAppInstallation = (db, connection, grant) => {
    let read = installations.get(connection.id);
    if (!read) {
      read = listedGitHubAppInstallation(db, connection, grant);
      installations.set(connection.id, read);
    }
    return read;
  };

  let started: Promise<Listing> | undefined;
  const choices = new Map<string | undefined, Promise<Choice>>();
  const choose = (repository?: string) => {
    const known = choices.get(repository);
    if (known) return known;
    started ??= resolveManagedGitHubIdentitySelection(db, run.companyId, {
      agentId: run.agentId, responsibleUserId: run.createdByUserId ?? run.responsibleUserId, allowStandingDelegation: false,
      listing: { installation, recheck: id => recheck.add(id) },
    });
    const choice: Promise<Choice> = started.then((listing): Choice | Promise<Choice> => listing.choose ? listing.choose(repository) : {});
    choices.set(repository, choice);
    return choice;
  };

  const byRepositoryOnly = new Set<string>();
  const recheck = new Set<string>();
  return {
    async select(connection: typeof toolConnections.$inferSelect): Promise<Choice> {
      if (!isGitHubAppConnection(connection)) return choose();
      const saved = savedGitHubRepositories(connection);
      for (const repository of saved.size ? saved : [undefined]) {
        const selected = await choose(repository);
        // Shared Apps are checked in the choice itself. An own or lent App, or a choice
        // without a repository, can win without a lookup. Check the winner here too.
        const winner = selected.grant?.connectionId === connection.id ? selected.grant : undefined;
        const read = winner ? installation(db, connection, winner) : installations.get(connection.id);
        if (read) {
          const answer = await read;
          if (!answer) {
            if (winner) recheck.add(connection.id);
            // Only a cold outage falls back to the choice without a repository.
            if (answer === undefined) {
              const fallback = await choose();
              if (fallback.grant?.connectionId === connection.id) return fallback;
            }
            if (recheck.has(connection.id)) return {};
            // A different saved repository might still need this App after restoration.
            continue;
          }
        }
        if (winner) {
          if ((await choose()).grant?.connectionId !== connection.id) byRepositoryOnly.add(connection.id);
          return selected;
        }
      }
      return {};
    },
    needsRefresh: (connectionId: string) => recheck.has(connectionId),
    /** No repository hint means every call goes to the default connection. A task outside standard mode can only read. */
    canCall(tool: { connectionId?: string | null; parametersSchema?: unknown; risk?: string }, workMode = "standard") {
      if (!tool.connectionId || !byRepositoryOnly.has(tool.connectionId)) return true;
      if (workMode === "skill_test" || (workMode !== "standard" && tool.risk !== "read")) return false;
      const properties = (tool.parametersSchema as { properties?: Record<string, unknown> } | null | undefined)?.properties;
      return !!properties && ("repo" in properties || "repository" in properties);
    },
  };
}

export type GitHubRunListing = ReturnType<typeof gitHubRunListing>;
