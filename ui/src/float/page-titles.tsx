import { isFloat } from "./float";

/** The title and headings that the Float drawing gives a page. Without the mark nothing is added to the page. */
export function FloatPageTitle({ children }: { children: string }) {
  return isFloat() ? <div className="fl-title"><h1>{children}</h1></div> : null;
}

export function FloatSectionTitle({ children }: { children: string }) {
  return isFloat() ? <h2 className="fl-h">{children}</h2> : null;
}
