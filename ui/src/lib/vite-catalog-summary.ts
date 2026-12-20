import { APP_DEFINITIONS } from "../../../packages/shared/src/app-definitions.generated";
import { APP_STORE_HIDDEN_SLUGS, CONNECTABLE_APP_SLUGS, getAppStoreDefinition } from "../../../packages/shared/src/app-definitions";

// Replay decisions must stay synchronous, even on the very first frame.
// The inline mail card only needs a console link, not the setup wizard.
// Vite evaluates this once from the shared sources and inlines the result;
// other consumers (e.g. Storybook) use exactly the same projection.
export function projectCatalog() {
  return {
    definitions: APP_DEFINITIONS.map(({ slug, urlPatterns }) => ({ slug, urlPatterns })),
    hidden: [...APP_STORE_HIDDEN_SLUGS],
    connectable: [...CONNECTABLE_APP_SLUGS],
    agentMailKeysUrl: getAppStoreDefinition("agentmail")!.methods[0]!.consoleLinks!.keys!,
  };
}
