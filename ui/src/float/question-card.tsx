/**
 * The question card in Float. It is Paperclip's own question form, so that everything that form can do stays: several
 * questions, choosing more than one, written answers with screenshots, drafts, checks, skip and cancel. These are the
 * parts Float adds to it, and `question-card.css` is its look, the same in the Inbox, a chat, a task and a project.
 */
import { useEffect, useLayoutEffect, useRef } from "react";
import { Check, Loader2, Undo2 } from "lucide-react";
import type { PaperclipQuestionResponse, PaperclipQuestionSet } from "@paperclipai/adapter-utils";
import { markdownToPlainText } from "@/lib/markdown-plain-text";
import { bytesOf } from "./leaving";
import "./question-card.css";

/** A name without its Markdown marks. "C#" keeps its sign, and "2. March" its number, which is a mark only in a list. */
function plain(text: string) {
  const number = /^\s*\d+[.)]\s+/.exec(text)?.[0] ?? "";
  return number + markdownToPlainText(text.slice(number.length).replace(/!\[[^\]]*\]\([^)]*\)/g, "")); // a screenshot is no word
}

/** The answer in the person's own words or the options' names, for the note with Undo. */
export function answerWords(questionSet: PaperclipQuestionSet, answers: PaperclipQuestionResponse["answers"]) {
  const words = questionSet.questions.flatMap((question) => {
    const answer = answers[question.id];
    const picked = (answer?.selectedOptionIds ?? []).map((id) => question.options?.find((option) => option.id === id)?.label ?? id);
    return [...picked, answer?.customText, answer?.text].map((word) => plain(word ?? "").trim()).filter(Boolean);
  });
  return words.join(", ") || "Sent";
}

/** How much an answer sends. One with a screenshot that is not uploaded yet cannot be sent in a page's last moment. */
export function answerBytes(answers: PaperclipQuestionResponse["answers"]) {
  return JSON.stringify(answers).includes("paperclip-question-image:") ? Infinity : bytesOf(answers);
}

/** What the free answer asks for, unless it only says "Other". Float shows no tick for it, so its words need a place. */
export function ownAnswerLabel(question: PaperclipQuestionSet["questions"][number]) {
  const label = question.customAnswer?.label?.trim();
  return label && !/^other\W*$/i.test(label) ? label : null;
}

/** What the free answer should hold, where a hint inside its field would be cut or go as soon as somebody writes. */
export function ownAnswerNote(question: PaperclipQuestionSet["questions"][number]) {
  const hint = question.customAnswer?.placeholder?.trim();
  return hint && (hint.length > 30 || ownAnswerLabel(question)) ? hint : null;
}

// Whether the last thing done was done with the keyboard: then the keyboard keeps its place when a card changes.
let keyboard = false;
if (typeof document !== "undefined") {
  document.addEventListener("keydown", () => { keyboard = true; }, true);
  document.addEventListener("pointerdown", () => { keyboard = false; }, true);
}

/** Stands in the card's place until its answer has arrived. `of` names that answer; Undo is there while it waits. */
export function HeldAnswer({ of, words, onUndo, phase, label = "You answered:" }: { of: string; words: string; onUndo: () => void; phase: "held" | "sending" | "sent"; label?: string }) {
  const box = useRef<HTMLDivElement>(null);
  // An answer that was refused brings the question back, and the keyboard with it.
  useLayoutEffect(() => {
    const here = box.current;
    const card = here?.parentElement;
    return () => {
      if (keyboard && here?.contains(document.activeElement)) requestAnimationFrame(() => card?.querySelector<HTMLElement>(".tc-question-page :is([role=radio], [role=checkbox], textarea, button:not([disabled]))")?.focus());
    };
  }, []);
  // Undo goes when the answer leaves; the keyboard stays on this line.
  useEffect(() => { if (phase !== "held" && keyboard && document.activeElement === document.body) box.current?.focus({ preventScroll: true }); }, [phase]);
  // What was pressed is gone now. The keyboard comes here, so that the next Tab is on Undo.
  useEffect(() => {
    const at = document.activeElement;
    if (keyboard && (!at || at === document.body || !at.getClientRects().length)) box.current?.focus({ preventScroll: true });
  }, []);
  const takeBack = () => {
    const card = box.current?.parentElement;
    onUndo();
    // And back into the card, once it is there again.
    if (keyboard) requestAnimationFrame(() => card?.querySelector<HTMLElement>("[role=radio], [role=checkbox], textarea, button:not([disabled])")?.focus());
  };
  return (
    <div ref={box} className="fl-held" role="status" tabIndex={-1} data-fl-held={of}>
      {phase === "sending" ? <Loader2 size={16} className="animate-spin" aria-hidden /> : <Check size={16} aria-hidden />}
      <p>{label} <b>{words}</b></p>
      {phase === "held" ? <button type="button" onClick={takeBack}><Undo2 size={15} aria-hidden />Undo</button> : null}
    </div>
  );
}
