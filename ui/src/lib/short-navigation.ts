import { CircleCheck, Folder, Inbox, LayoutDashboard, Network, Repeat } from "lucide-react";

/** The pages of the short sidebar, in their first order. One more page is one more line. */
export const SHORT_PAGES = [
  { label: "Inbox", to: "/decisions", icon: Inbox },
  { label: "Projects", to: "/projects", icon: Folder },
  { label: "Tasks", to: "/issues", icon: CircleCheck },
  { label: "Agents", to: "/agents/all", icon: Network },
  { label: "Routines", to: "/routines", icon: Repeat },
  { label: "Dashboard", to: "/dashboard", icon: LayoutDashboard },
] as const;

/** The full sidebar's initial pages and default pins. */
export const INITIAL_PAGES = ["new-task", "/issues", "/decisions"];
export const DEFAULT_PINS = [...INITIAL_PAGES, "/apps"];

/** Kept in the pin list itself. Drawing ignores it, like any entry it does not know. */
const addedMark = (page: string) => `added:${page}`;

/**
 * Adds each page to a person's pins once, so that everybody starts with all of them and a page they unpin
 * afterwards stays away. Answers the same array when there is nothing left to add.
 *
 * The first time, a list with only the two default pages of these, Tasks and right behind it Inbox, takes the
 * order above. Any other list is somebody's own: its order stays, and the missing pages follow it.
 * A page that is new later goes behind the one that stands before it above.
 */
export function withShortPages(pins: string[]): string[] {
  const pages: string[] = SHORT_PAGES.map((page) => page.to);
  const due = pages.filter((page) => !pins.includes(addedMark(page)));
  if (!due.length) return pins;
  let list = [...pins];
  if (due.length === pages.length) {
    const mine = list.filter((key) => pages.includes(key));
    // Look at the whole list, not just at its pages. A task between Tasks and
    // Inbox is an arrangement; a task after the pair is not.
    const tasks = list.indexOf("/issues");
    const originalPair = mine.length === 2 && tasks !== -1 && list[tasks + 1] === "/decisions";
    if (!mine.length || originalPair) {
      const at = originalPair ? tasks : list.indexOf("new-task") + 1;
      if (originalPair) list.splice(at, 2);
      list.splice(at, 0, ...pages.filter(page => !list.includes(page)));
    } else {
      const last = Math.max(...mine.map((key) => list.indexOf(key)));
      list.splice(last + 1, 0, ...pages.filter((page) => !list.includes(page)));
    }
  } else {
    for (const page of due) {
      if (list.includes(page)) continue;
      const before = pages.slice(0, pages.indexOf(page)).reverse().find((key) => list.includes(key));
      list.splice(before ? list.indexOf(before) + 1 : 0, 0, page);
    }
  }
  return [...list, ...due.map(addedMark)];
}
