import { APP_DEFINITIONS } from "../../../packages/shared/src/app-definitions.generated";
import {
  APP_STORE_HIDDEN_SLUGS,
  CONNECTABLE_APP_SLUGS,
  getAppStoreDefinition,
} from "../../../packages/shared/src/app-definitions";

/**
 * The few catalog facts that code outside connection setup reads. The whole
 * catalog is about 1 MB, so vite.config.ts computes this once per build and
 * inlines the result (see `app-catalog-summary.ts`). Always derive a value
 * from the shared catalog; never write one by hand.
 */
export function summarizeAppCatalog() {
  return {
    apps: APP_DEFINITIONS.map(({ slug, urlPatterns }) => ({ slug, urlPatterns })),
    connectableSlugs: [...CONNECTABLE_APP_SLUGS],
    hiddenSlugs: [...APP_STORE_HIDDEN_SLUGS],
    agentMailApiKeysUrl: getAppStoreDefinition("agentmail")!.methods[0]!.consoleLinks!.keys!,
  };
}
