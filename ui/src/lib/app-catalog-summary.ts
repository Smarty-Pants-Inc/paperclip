import { summarizeAppCatalog } from "./vite-app-catalog-summary";

/** Set by vite.config.ts. A production build drops the other branch below, and with it the whole catalog. */
declare const __PAPERCLIP_APP_CATALOG_SUMMARY__: ReturnType<typeof summarizeAppCatalog>;

/** Tests and Storybook run without that config, so they compute the same summary when they load. */
export const appCatalogSummary = typeof __PAPERCLIP_APP_CATALOG_SUMMARY__ === "undefined"
  ? summarizeAppCatalog()
  : __PAPERCLIP_APP_CATALOG_SUMMARY__;
