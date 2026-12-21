import { projectCatalog } from "./vite-catalog-summary";

declare const __PAPERCLIP_CATALOG_SUMMARY__: ReturnType<typeof projectCatalog>;
export const catalogSummary = typeof __PAPERCLIP_CATALOG_SUMMARY__ === "undefined"
  ? projectCatalog()
  : __PAPERCLIP_CATALOG_SUMMARY__;
