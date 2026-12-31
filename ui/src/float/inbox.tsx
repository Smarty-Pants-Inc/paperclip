/**
 * The Inbox in Float. Today's page stays underneath: it reads, filters, saves and draws every card as before. These are
 * the parts that stand around those cards while Float is on: the title, one row for each card that opens in place, what
 * asks for an answer before what is only to read, and the lines that lead to Waiting and History.
 */
import { useCallback, useEffect, useLayoutEffect, useRef, useState, type ReactNode, type Ref } from "react";
import { Archive, Building2, ChevronLeft, CircleHelp, Clock, Ellipsis, FileText, History, Info, Search, Send, TriangleAlert, UserRoundX, X } from "lucide-react";
import { attentionCardKind, attentionCardType, type AttentionItem, type AttentionReceipt, type AttentionViewCounts } from "@paperclipai/shared";
import { NeedsYouReceiptCard } from "@/components/coordinator/NeedsYouCardParts";
import { attentionDeepLinkable, attentionDetailLine } from "@/lib/attention";
import { attentionReceiptLine } from "@/lib/attention-views";
import { coordinatorCardDetail, coordinatorCardTitle } from "@/lib/coordinator-attention";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import { Link } from "@/lib/router";
import { timeAgo } from "@/lib/timeAgo";
import { isFloat } from "./float";
import { Empty, FloatMenu, Group, Heading, Kind, RoundButton, Row, Segments, type FloatMenuItem } from "./parts";
import "./inbox.css";

export type InboxShow = "all" | "answer" | "read";

/** A card with nothing to answer: it only tells something. */
function asksNothing(item: AttentionItem) {
  if (item.providerLimit) return item.providerLimit.state !== "needs_retry";
  return attentionCardType(item) === "budget_stop" && item.subject.metadata?.thresholdType === "soft";
}

export const NEEDS_ANSWER = "Needs your answer";
export const TO_READ = "To read";

/** What needs an answer first, then what is to read; each keeps the order it came in. */
export function inboxGroups(items: readonly AttentionItem[], show: InboxShow): [string, AttentionItem[]][] {
  const groups: [string, AttentionItem[]][] = [
    [NEEDS_ANSWER, show === "read" ? [] : items.filter((item) => !asksNothing(item))],
    [TO_READ, show === "answer" ? [] : items.filter(asksNothing)],
  ];
  return groups.filter(([, list]) => list.length > 0);
}

export const inboxNote = (items: readonly AttentionItem[]) => {
  const count = items.filter((item) => !asksNothing(item)).length;
  return count === 0 ? "Nothing waits for you" : `${count} ${count === 1 ? "thing waits" : "things wait"} for you`;
};

type HeadProps = {
  title: string;
  note?: ReactNode;
  /** The way back, on a page under the Inbox. */
  back?: string;
  onBack?: () => void;
  show?: InboxShow;
  onShow?: (show: InboxShow) => void;
  search?: { query: string; onChange: (query: string) => void; label: string };
  menu?: FloatMenuItem[];
};

export function InboxHead({ title, note, back, onBack, show, onShow, search, menu }: HeadProps) {
  const [searching, setSearching] = useState(false);
  const field = useRef<HTMLInputElement>(null);
  const buttons = useRef<HTMLDivElement>(null);
  // Closing the search gives the keyboard back to the button that opened it.
  const closeSearch = () => { search?.onChange(""); setSearching(false); buttons.current?.querySelector("button")?.focus(); };
  const open = !!search && (searching || search.query !== "");
  useEffect(() => { if (searching) field.current?.focus(); }, [searching]);
  const tools = search || menu ? (
    <div ref={buttons} className="fl-in-tools">
      {search ? <RoundButton label={open ? "Close search" : search.label} aria-expanded={open}
        onClick={() => { if (open) closeSearch(); else setSearching(true); }}>
        {open ? <X size={18} aria-hidden /> : <Search size={18} aria-hidden />}
      </RoundButton> : null}
      {menu ? <FloatMenu items={menu} trigger={<RoundButton label="More" data-attention-view-menu><Ellipsis size={18} aria-hidden /></RoundButton>} /> : null}
    </div>
  ) : null;
  return (
    <header className="fl-in-head">
      {back ? <Link className="fl-in-back" to={back} replace onClick={onBack}><ChevronLeft size={16} aria-hidden />Inbox</Link> : null}
      <div className="fl-title">
        <div className="fl-title-text"><h1>{title}</h1>{note ? <p>{note}</p> : null}</div>
        {tools ? <div className="fl-title-aside">{tools}</div> : null}
      </div>
      {show && onShow ? (
        <div className="fl-in-bar">
          <Segments label="Show" value={show} onChange={onShow}
            options={[{ value: "all", label: "All" }, { value: "answer", label: "Needs an answer" }, { value: "read", label: TO_READ }]} />
        </div>
      ) : null}
      {open ? <input ref={field} type="search" className="fl-in-search" value={search.query} aria-label={search.label} placeholder="Search…"
        onChange={(event) => search.onChange(event.target.value)}
        onKeyDown={(event) => { if (event.key === "Escape") closeSearch(); }} /> : null}
    </header>
  );
}

/** The Inbox's own menu. The other piles show only when something is in them. */
export function inboxMenu(counts: AttentionViewCounts, viewHref: (view: "archived" | "unassigned" | "company") => string, historyHref: string): FloatMenuItem[] {
  return [
    { label: "History", to: historyHref, icon: <History size={16} aria-hidden /> },
    { label: counts.archived ? `Archived · ${counts.archived}` : "Archived", to: viewHref("archived"), icon: <Archive size={16} aria-hidden /> },
    ...(counts.unassigned ? [{ label: `No owner yet · ${counts.unassigned}`, to: viewHref("unassigned"), icon: <UserRoundX size={16} aria-hidden /> }] : []),
    ...(counts.company ? [{ label: `Company alerts · ${counts.company}`, to: viewHref("company"), icon: <Building2 size={16} aria-hidden /> }] : []),
  ];
}

function kindOf(item: AttentionItem) {
  if (asksNothing(item)) return { icon: <Info size={17} aria-hidden />, problem: false };
  if (attentionCardKind(item) === "problem") return { icon: <TriangleAlert size={17} aria-hidden />, problem: true };
  const type = attentionCardType(item);
  if (type === "answer_questions" || type === "make_choice") return { icon: <CircleHelp size={17} aria-hidden />, problem: false };
  if (type === "review_task" || type === "review_deliverable" || type === "review_items" || type === "review_plan") return { icon: <FileText size={17} aria-hidden />, problem: false };
  return { icon: <Send size={17} aria-hidden />, problem: false };
}

function words(item: AttentionItem) {
  const asked = item.sourceKind === "issue_thread_interaction" || item.sourceKind === "decision" ? item.subject.title?.trim() : null;
  const title = item.providerLimit ? "Provider usage limit" : asked || coordinatorCardTitle(item);
  const task = item.relatedIssue?.title;
  const why = item.sourceKind === "issue_thread_interaction" || item.sourceKind === "decision"
    ? attentionDetailLine(item) ?? task
    : coordinatorCardDetail(item, attentionDetailLine(item));
  const more = why && !why.includes(title) ? why : null; // one that has the title in it stands whole in the card
  return { title, more, note: [item.project?.name, more ?? task].filter(Boolean).join(" · ") };
}

/**
 * One row is open at a time. A card picked with the keyboard or the pointer opens its row. The pick is taken in while the
 * page draws, so that the card is there before the keyboard's focus looks for it.
 */
export function useOpenRow(picked: string | null) {
  const [state, setState] = useState<{ open: string | null; picked: string | null }>({ open: null, picked: null });
  if (picked !== state.picked) setState({ open: picked ?? state.open, picked });
  const setOpen = useCallback((id: string, open: boolean) => setState((now) => ({ ...now, open: open ? id : now.open === id ? null : now.open })), []);
  return [state.open, setOpen] as const;
}

type InboxRowProps = {
  item: AttentionItem;
  open: boolean;
  onOpenChange: (id: string, open: boolean) => void;
  /** The keyboard has come into this row. */
  onEnter: (id: string) => void;
  /** A saved link names this card, or its answer is being saved. */
  forceOpen: boolean;
  ended: boolean;
  ref?: Ref<HTMLDivElement>;
  children: () => ReactNode;
};

/** One thing, one row. It opens in place, and what was opened stays drawn, so that half a written answer survives. */
export function InboxRow({ item, open: chosen, onOpenChange, onEnter, forceOpen, ended, ref, children }: InboxRowProps) {
  const open = chosen || forceOpen;
  const [drawn, setDrawn] = useState(open);
  if (open && !drawn) setDrawn(true);
  const { title, more, note } = words(item);
  const kind = kindOf(item);
  const body = useRef<HTMLDivElement>(null);
  // Say each thing once: the card's own heading, and the summary under it, are left to screen readers when the row says
  // the same. Nothing else is: an option, a draft or a task in the card may well have the card's name, also as a heading.
  // So each card marks its own heading, and no other one is looked for. Some cards get their words later than the row.
  useLayoutEffect(() => {
    const card = body.current;
    if (!card) return;
    const mark = () => card.querySelectorAll("[data-card-heading], [data-card-heading] + p:not([role]), h2[data-decision-prompt], [data-decision-prompt] p, [data-decision-note] p").forEach((line) => {
      const text = line.textContent?.trim();
      line.toggleAttribute("data-fl-said", !!text && (text === title || (!ended && text === more)));
    });
    mark();
    const later = new MutationObserver(mark);
    later.observe(card, { childList: true, characterData: true, subtree: true });
    return () => later.disconnect();
  }, [title, more, ended, drawn]);
  return (
    <div
      ref={ref}
      className="fl-in-item"
      onFocus={() => onEnter(item.id)}
      // Until its card is drawn, the row stands for it: the arrow keys and a saved link find it here.
      {...(drawn ? {} : {
        "data-attention-card": item.id,
        id: attentionDeepLinkable(item) ? `coordinator-decision-${item.subject.id}` : undefined,
        tabIndex: -1,
      })}
    >
      <Row
        icon={<Kind tone={kind.problem ? "problem" : undefined}>{kind.icon}</Kind>}
        title={<span className={ANALYTICS_MASK_CLASS}>{title}</span>}
        note={ended ? "No longer stuck. Nothing for you to do." : <span className={ANALYTICS_MASK_CLASS}>{note}</span>}
        end={<time dateTime={item.activityAt} title={new Date(item.activityAt).toLocaleString()}>{timeAgo(item.activityAt)}</time>}
        open={open}
        onOpenChange={(next) => onOpenChange(item.id, next)}
      >
        {drawn ? <div ref={body} className="fl-in-card">{children()}</div> : null}
      </Row>
    </div>
  );
}

/** What happened to your own requests: to read, then to put away. */
export function InboxReceipts({ receipts, userLabelMap, onDismiss, dismissingId, heading }: {
  receipts: readonly AttentionReceipt[];
  userLabelMap: ReadonlyMap<string, string>;
  onDismiss: (receipt: AttentionReceipt) => void;
  dismissingId: string | null | undefined;
  heading: boolean;
}) {
  if (!receipts.length) return null;
  return (
    <div>
      {heading ? <Heading>{TO_READ}</Heading> : null}
      <Group>
        {receipts.map((receipt) => (
          <Row
            key={receipt.id}
            icon={<Kind><Info size={17} aria-hidden /></Kind>}
            title={<span className={ANALYTICS_MASK_CLASS}>{receipt.title ?? "Your request"}</span>}
            note={<span className={ANALYTICS_MASK_CLASS}>{attentionReceiptLine(receipt, userLabelMap).replace(/@/g, "")}</span>}
            end={<time dateTime={receipt.createdAt}>{timeAgo(receipt.createdAt)}</time>}
          >
            <div className="fl-in-card">
              <NeedsYouReceiptCard receipt={receipt} userLabelMap={userLabelMap} onDismiss={onDismiss} dismissing={dismissingId === receipt.id} />
            </div>
          </Row>
        ))}
      </Group>
    </div>
  );
}

/** One line under the cards, only when something waits. */
export function WaitingLine({ count, to, onPress }: { count: number | undefined; to: string; onPress: () => void }) {
  if (!count) return null;
  return (
    <div className="fl-in-waiting" onClickCapture={onPress}>
      <Group>
        <Row icon={<Kind><Clock size={17} aria-hidden /></Kind>} title="Waiting" note={`${count} ${count === 1 ? "thing waits" : "things wait"} for a time or a retry`} to={to} />
      </Group>
    </div>
  );
}

export const InboxEmpty = ({ title, children }: { title: string; children?: ReactNode }) => <Empty title={title}>{children}</Empty>;

/** The page's class while Float is on; nothing otherwise. */
export const inboxPageClass = () => (isFloat() ? " fl-page fl-inbox" : "");
