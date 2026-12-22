import { AsyncLocalStorage } from "node:async_hooks";
import type { toolConnections } from "@paperclipai/db";
import type { resolveManagedGitHubIdentitySelection } from "./git-credentials.js";
import type { resolveGitHubAppInstallation } from "./github-app-credentials.js";

type Selection = ReturnType<typeof resolveManagedGitHubIdentitySelection>;
type Installation = ReturnType<typeof resolveGitHubAppInstallation>;

// One repository choice can consult every shared App. Share even in-flight
// lookups and failures, but only inside this listing's managed selections.
export const listingInstallations = new AsyncLocalStorage<Map<string, Installation>>();

// Each new repository costs a run several database reads. A connection that no choice picks for its first 25
// saved repositories is not listed; a call for one of its repositories still chooses it.
const REPOSITORIES_TRIED = 25;

export function createGitHubRunListing() {
  const installations = new Map<string, Installation>();
  const choices = new Map<string | undefined, Selection>();
  const choose = (select: (repository?: string) => Selection, repository?: string) => {
    let choice = choices.get(repository);
    if (!choice) {
      choice = listingInstallations.run(installations, select, repository);
      choices.set(repository, choice);
    }
    return choice;
  };
  // Two Apps can save the same first repository, and one choice picks one of them. So try each saved repository
  // until a choice picks this connection. If none does, the first repository's answer stands, a failure included.
  return async (connection: typeof toolConnections.$inferSelect, select: (repository?: string) => Selection) => {
    const config = connection.config.methodConfig as Record<string, unknown> | undefined;
    const saved = typeof config?.repositories === "string"
      ? [...new Set(config.repositories.split(/[,\n]/).map(repository => repository.trim().toLowerCase()).filter(Boolean))]
      : [];
    const first = choose(select, saved[0]);
    for (const repository of saved.slice(0, REPOSITORIES_TRIED)) {
      const selected = await choose(select, repository).catch(() => undefined);
      if (selected?.grant?.connectionId === connection.id) return selected;
    }
    return first;
  };
}

export type GitHubRunListing = ReturnType<typeof createGitHubRunListing>;
