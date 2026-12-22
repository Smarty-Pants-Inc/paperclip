import { AsyncLocalStorage } from "node:async_hooks";
import type { toolConnections } from "@paperclipai/db";
import type { resolveManagedGitHubIdentitySelection } from "./git-credentials.js";
import type { resolveGitHubAppInstallation } from "./github-app-credentials.js";

type Selection = ReturnType<typeof resolveManagedGitHubIdentitySelection>;
type Installation = ReturnType<typeof resolveGitHubAppInstallation>;

// One repository choice can consult every shared App. Share even in-flight
// lookups and failures, but only inside this listing's managed selections.
export const listingInstallations = new AsyncLocalStorage<Map<string, Installation>>();

export function createGitHubRunListing() {
  const installations = new Map<string, Installation>();
  const choices = new Map<string | undefined, Selection>();
  return (connection: typeof toolConnections.$inferSelect, select: (repository?: string) => Selection) => {
    const config = connection.config.methodConfig as Record<string, unknown> | undefined;
    const repository = typeof config?.repositories === "string"
      ? config.repositories.split(/[,\n]/, 1)[0]?.trim().toLowerCase() || undefined
      : undefined;
    let choice = choices.get(repository);
    if (!choice) {
      choice = listingInstallations.run(installations, select, repository);
      choices.set(repository, choice);
    }
    return choice;
  };
}

export type GitHubRunListing = ReturnType<typeof createGitHubRunListing>;
