import type { AppDefinition } from "./types/app-definition.js";

/**
 * Connector types contributed by enabled plugins (see `plugin-apps.ts`). The
 * host replaces the whole set whenever it reads plugin state, and the board UI
 * replaces it from each gallery response, so a disabled plugin's apps drop out
 * of every lookup in `app-definitions.ts`. Slugs are namespaced, so this set
 * can never shadow a built-in app.
 *
 * Kept apart from the built-in catalog, so that recording a gallery response
 * does not load that catalog.
 */
let pluginAppDefinitions = new Map<string, AppDefinition>();

export function setPluginAppDefinitions(definitions: readonly AppDefinition[]): void {
  pluginAppDefinitions = new Map(definitions.filter((app) => app.plugin).map((app) => [app.slug, app]));
}

export function listPluginAppDefinitions(): AppDefinition[] {
  return [...pluginAppDefinitions.values()];
}

export function getPluginAppDefinition(slug: string): AppDefinition | null {
  return pluginAppDefinitions.get(slug) ?? null;
}
