import { refreshThemeColor } from "@/context/ThemeContext";

const UI_THEME_ID = /^[a-z0-9][a-z0-9-]{0,31}$/;

/** Themes this server's page offers, from <meta name="paperclip-ui-themes" content="id:Label,id:Label">. Empty when the page has no tag; an entry with an invalid or repeated id is left out. */
export const UI_THEMES = (typeof document === "undefined" ? "" : document.querySelector('meta[name="paperclip-ui-themes"]')?.getAttribute("content") ?? "")
  .split(",")
  .map((entry) => entry.trim())
  .filter(Boolean)
  .map((entry) => {
    const [id, label] = entry.split(":");
    return { id: id.trim(), label: (label ?? id).trim() };
  })
  .filter(({ id }, index, all) => UI_THEME_ID.test(id) && all.findIndex((theme) => theme.id === id) === index);

/** Applies a theme to the open page at once; other pages pick it up at their next load. */
export function applyUiThemeToDocument(themeId: string | null) {
  if (themeId) document.documentElement.dataset.uiTheme = themeId;
  else delete document.documentElement.dataset.uiTheme;
  refreshThemeColor();
}
