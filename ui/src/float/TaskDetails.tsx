import { useCallback, useEffect, useLayoutEffect, useRef, useSyncExternalStore, type ReactNode } from "react";
import { ChevronRight, FileText, PanelRight, Paperclip } from "lucide-react";
import type { Agent, Issue, IssueAttachment } from "@paperclipai/shared";
import { StatusGlyph } from "@/components/StatusGlyph";
import { Link } from "@/lib/router";
import { createIssueDetailPath } from "@/lib/issueDetailBreadcrumb";
import { taskStatusLabel } from "@/lib/task-status-presentation";
import { agentUrl, projectUrl } from "@/lib/utils";
import { isFloat } from "./float";
import "./task-details.css";

// Shown or not is one choice for every task, kept while the page is open. Until the person chooses, the Details are open
// where they fit beside the conversation.
const FITS = "(width >= 75rem)";
let chosen: boolean | null = null;
const listeners = new Set<() => void>();
const subscribe = (listener: () => void) => {
  if (!isFloat()) return () => {};
  const query = window.matchMedia(FITS);
  listeners.add(listener);
  query.addEventListener("change", listener);
  return () => { listeners.delete(listener); query.removeEventListener("change", listener); };
};
const choose = (open: boolean) => { chosen = open; listeners.forEach((listener) => listener()); };
const isOpen = () => isFloat() && (chosen ?? window.matchMedia(FITS).matches);

/**
 * What the round Details button of a task does. The side panel keeps the full list; while it is open the button closes it.
 * On a phone that button is on the task's card, or in the toolbar one brings along from the Inbox (`onCard`): the top offers none.
 * It also marks <html> with what stands beside the conversation, for the styles: a :has() over a long conversation is slow.
 */
export function useTaskDetails({ chat, phone, panelOpen, sheetOpen, togglePanel }: { chat: boolean; phone: boolean; panelOpen: boolean; sheetOpen: boolean; togglePanel: () => void }) {
  const giveBack = useKeyboardFollows(phone ? sheetOpen : panelOpen, phone);
  const wanted = useSyncExternalStore(subscribe, isOpen, () => false);
  const on = isFloat() && !chat && !phone;
  const beside = phone ? "none" : panelOpen ? "panel" : on && wanted ? "details" : "none";
  useLayoutEffect(() => {
    if (!isFloat()) return;
    const { dataset } = document.documentElement;
    dataset.floatTalk = chat ? "chat" : "task";
    dataset.floatBeside = beside;
    return () => { delete dataset.floatTalk; delete dataset.floatBeside; };
  }, [chat, beside]);
  const toggle = useCallback(() => (panelOpen ? togglePanel() : choose(!wanted)), [panelOpen, togglePanel, wanted]);
  const onCard = isFloat() && !chat && phone;
  return on ? { open: panelOpen || wanted, here: wanted, onCard, toggle, giveBack } : { open: panelOpen, here: false, onCard, toggle: togglePanel, giveBack };
}

const PANEL = '[aria-label="Side panel"]';
/**
 * Where the keyboard goes. "All details" and a file open the side panel in place of the Details: the keyboard follows
 * into the panel, and comes back to the same row when it closes. On a phone the list covers the page and takes the
 * keyboard itself; `giveBack` returns it to the button that opened the list.
 */
function useKeyboardFollows(open: boolean, phone: boolean) {
  const from = useRef<HTMLElement | null>(null);
  useLayoutEffect(() => {
    if (!isFloat()) return;
    const now = document.activeElement as HTMLElement | null;
    if (!open) {
      if (!phone && (now === document.body || now?.closest(PANEL))) from.current?.focus();
      if (!phone) from.current = null;
      return;
    }
    from.current = phone || now?.closest(".fl-details") ? now : null;
    if (phone || !from.current) return;
    const enter = () => {
      const panel = document.querySelector<HTMLElement>(PANEL);
      if (!panel) return false;
      panel.tabIndex = -1;
      panel.focus({ preventScroll: true });
      return true;
    };
    if (enter()) return;
    const observer = new MutationObserver(() => { if (enter()) observer.disconnect(); });
    observer.observe(document.body, { subtree: true, childList: true });
    return () => observer.disconnect();
  }, [open, phone]);
  return useCallback((event: Event) => {
    if (!isFloat() || !from.current?.isConnected) return;
    event.preventDefault();
    from.current.focus();
  }, []);
}

let allWanted = false;
/** "All details" means the full list, also when the side panel last showed a file. The panel opens with that list then. */
export function useAllDetails(openList: () => void) {
  useEffect(() => {
    if (!allWanted) return;
    allWanted = false;
    openList();
  });
}

const MOST = 8;
type TaskDetailsProps = {
  issue: Issue;
  /** The side panel stands in their place. They stay in the page, so that the keyboard finds its row again. */
  hidden: boolean;
  status: ReactNode;
  who: { name: string; agent?: Agent | null } | null;
  steps: readonly Issue[];
  attachments: readonly IssueAttachment[];
  onOpenAttachment: (id: string, name: string) => void;
  onMore: () => void;
};
/** The Details beside a task's conversation: its state, project, who does it, its steps and its files. */
export function TaskDetails({ issue, hidden, status, who, steps, attachments, onOpenAttachment, onMore }: TaskDetailsProps) {
  const own = steps.filter((step) => step.parentId === issue.id && !step.hiddenAt);
  const documents = issue.documentSummaries ?? [];
  const files = attachments.filter((file) => !file.issueCommentId);
  return (
    <aside className="fl-details" hidden={hidden} aria-label="Details" data-testid="float-task-details">
      <h3>Details</h3>
      <dl>
        <div><dt>Status</dt><dd>{status}</dd></div>
        {issue.project ? <div><dt>Project</dt><dd><Link to={projectUrl(issue.project)} title={issue.project.name}>{issue.project.name}</Link></dd></div> : null}
        {who ? <div><dt>Who</dt><dd>{who.agent ? <Link to={agentUrl(who.agent)} title={who.name}>{who.name}</Link> : <span title={who.name}>{who.name}</span>}</dd></div> : null}
        {issue.identifier ? <div><dt>Number</dt><dd><span>{issue.identifier}</span></dd></div> : null}
      </dl>
      {own.length ? (
        <>
          <h3>Steps</h3>
          {own.slice(0, MOST).map((step) => (
            <Link key={step.id} className="fl-details-row" to={createIssueDetailPath(step.identifier ?? step.id)} title={step.title}>
              <StatusGlyph status={step.status} size="sm" title={taskStatusLabel(step.status)} /><span>{step.title}</span>
            </Link>
          ))}
        </>
      ) : null}
      {documents.length || files.length ? (
        <>
          <h3>Files</h3>
          {documents.slice(0, MOST).map((file) => (
            <Link key={file.id} className="fl-details-row" to={{ hash: `#document-${encodeURIComponent(file.key)}` }} title={file.title ?? file.key}>
              <FileText size={15} aria-hidden /><span>{file.title || file.key}</span><ChevronRight size={15} aria-hidden />
            </Link>
          ))}
          {files.slice(0, Math.max(0, MOST - documents.length)).map((file) => (
            <button key={file.id} type="button" className="fl-details-row" title={file.originalFilename ?? undefined} onClick={() => onOpenAttachment(file.id, file.originalFilename ?? "File")}>
              <Paperclip size={15} aria-hidden /><span>{file.originalFilename ?? "File"}</span><ChevronRight size={15} aria-hidden />
            </button>
          ))}
        </>
      ) : null}
      <button type="button" className="fl-details-row fl-details-more" onClick={() => { allWanted = true; onMore(); }}><PanelRight size={15} aria-hidden /><span>All details</span></button>
    </aside>
  );
}
