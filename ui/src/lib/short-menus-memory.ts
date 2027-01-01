// Snapshot the same mark as index.html, not the last health response. A tab
// keeps its workspace and open forms even if the server restarts underneath it.
const hidden = typeof document === "undefined" ? [] :
  document.head.querySelector<HTMLMetaElement>('meta[name="paperclip-hidden-menus"]')?.content.split(" ") ?? [];

export function savedShortMenus(): boolean {
  return hidden.includes("navigation.advanced");
}

export const hideAddWebhook = hidden.includes("routines.addWebhook");
