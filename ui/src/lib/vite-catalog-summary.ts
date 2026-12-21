import { APP_DEFINITIONS } from "../../../packages/shared/src/app-definitions.generated";
import {
  APP_STORE_HIDDEN_SLUGS,
  CONNECTABLE_APP_SLUGS,
  appSupportsAutomaticOAuth,
  getAppStoreDefinition,
} from "../../../packages/shared/src/app-definitions";

// Replay decisions must stay synchronous, even on the very first frame.
// Headers use the name to resolve the local brand mark. The inline mail
// card only needs a console link, not the setup wizard.
// Vite evaluates this once from the shared sources and inlines the result;
// other consumers (e.g. Storybook) use exactly the same projection.
export function projectCatalog() {
  return {
    definitions: APP_DEFINITIONS.map((app) => ({
      slug: app.slug,
      name: app.name,
      urlPatterns: app.urlPatterns,
      automaticSignIn: app.methods.length === 1 && appSupportsAutomaticOAuth(app),
    })),
    hidden: [...APP_STORE_HIDDEN_SLUGS],
    connectable: [...CONNECTABLE_APP_SLUGS],
    agentMailKeysUrl: getAppStoreDefinition("agentmail")!.methods[0]!.consoleLinks!.keys!,
  };
}
