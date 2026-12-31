import { refreshThemeColor } from "@/context/ThemeContext";

const UI_THEME_ID = /^[a-z0-9][a-z0-9-]{0,31}$/;

/** Themes this server offers on this page: the "id:Label,id:Label" list it wrote on <html>. An entry with an invalid or repeated id is left out. */
export const UI_THEMES = (typeof document === "undefined" ? "" : document.documentElement.dataset.uiThemes ?? "")
  .split(",")
  .map((entry) => entry.trim())
  .filter(Boolean)
  .map((entry) => {
    const [id, label] = entry.split(":");
    return { id: id.trim(), label: (label ?? id).trim() };
  })
  .filter(({ id }, index, all) => UI_THEME_ID.test(id) && all.findIndex((theme) => theme.id === id) === index);

/** A theme this page does not offer counts as none. */
export const offeredUiTheme = (themeId: string | null | undefined) => UI_THEMES.find((theme) => theme.id === themeId)?.id ?? null;

/** Applies a theme to the open page at once; other pages pick it up at their next load. */
export function applyUiThemeToDocument(themeId: string | null) {
  if (themeId) document.documentElement.dataset.uiTheme = themeId;
  else delete document.documentElement.dataset.uiTheme;
  refreshThemeColor();
}
