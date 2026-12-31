/**
 * Whether this server serves the Float look. With `PAPERCLIP_UI_FLOAT=true` the server writes `data-ui-float` on <html>
 * (server/src/ui-branding.ts), so it is known before the first paint and does not change while the page is open.
 */
export const isFloat = () => typeof document !== "undefined" && document.documentElement.hasAttribute("data-ui-float");
