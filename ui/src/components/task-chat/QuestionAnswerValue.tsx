import type { PaperclipQuestionSet, PaperclipQuestionResponse } from "@paperclipai/adapter-utils";
import { hasTextConstraints } from "@/lib/question-card";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import { cn } from "@/lib/utils";
import { memo, useCallback, useContext, useRef, useState } from "react";
import { MarkdownBody } from "@/components/MarkdownBody";
import { ImageGalleryModal, type GalleryMediaItem } from "@/components/ImageGalleryModal";
import { IssueGalleryContext } from "@/context/IssueGalleryContext";

// Anything the Markdown renderer could read as syntax, a link, a mention or an
// image keeps the rich path so its rendering stays unchanged. Plain answers are
// rendered as their exact text without asking the Markdown parser to do work.
// Every alternative is linear in the answer's length: any '@' (a possible email
// or mention) and any '://' (a possible link) take the rich path, so a long
// pasted token can't make the check rescan each suffix.
const RICH_ANSWER_CONTENT = /[\r\n\t\\`*_~\[\]@]|<\/?[A-Za-z!]|&(?:#\d+|#x[0-9a-f]+|[a-z][a-z0-9]+);|:\/\/|\bwww\.|\b[A-Z][A-Z0-9]*-\d+\b/i;
const RICH_ANSWER_LINE_START = /^(?: {0,3}(?:#{1,6}(?:\s|$)|>|[-+](?:\s|$)|\d+[.)](?:\s|$)|-{3,}\s*$|=+\s*$)| {4}|\t)/m;

export function isPlainQuestionAnswerText(text: string): boolean {
  if (!text) return true;
  return !RICH_ANSWER_CONTENT.test(text) && !RICH_ANSWER_LINE_START.test(text);
}

export function QuestionAnswerValue({ choices, written, plain = false, onAccent = false }: {
  choices: string[];
  written?: string | null;
  plain?: boolean;
  onAccent?: boolean;
}) {
  const openGallery = useContext(IssueGalleryContext);
  const [image, setImage] = useState<GalleryMediaItem | null>(null);
  const trigger = useRef<HTMLImageElement | null>(null);
  const handleImageClick = useCallback((src: string, element: HTMLImageElement) => {
    if (openGallery?.(src)) return;
    trigger.current = element;
    setImage({ id: src, contentPath: src, contentType: "image/*", originalFilename: element.alt || "Screenshot" });
  }, [openGallery]);
  if (!choices.length && !written) return <>No answer</>;
  return <>
    {choices.length > 0 && (
      <span className="inline-flex flex-wrap items-center gap-x-1">
        {choices.map((choice, index) => {
          const suffix = index < choices.length - 1 ? "," : "";
          const markdownClassName = cn("tc-question-markdown-inline", onAccent && "paperclip-markdown-on-accent");
          if (isPlainQuestionAnswerText(choice)) {
            return (
              <MarkdownBody
                key={`${index}-${choice}`}
                plainText
                className={markdownClassName}
                mediaMode="render"
                linkIssueReferences={true}
                onImageClick={handleImageClick}
              >
                {`${choice}${suffix}`}
              </MarkdownBody>
            );
          }
          return (
            <span key={`${index}-${choice}`} className="inline">
              <MarkdownBody
                className={markdownClassName}
                mediaMode="render"
                linkIssueReferences={true}
                onImageClick={handleImageClick}
              >
                {choice}
              </MarkdownBody>
              {suffix}
            </span>
          );
        })}
      </span>
    )}
    {written && (plain ? <div className="whitespace-pre-wrap">{written}</div> :
      <MarkdownBody plainText={isPlainQuestionAnswerText(written)} className={cn("tc-question-markdown", onAccent && "paperclip-markdown-on-accent")} softBreaks mediaMode="render" linkIssueReferences={true} onImageClick={handleImageClick}>{written}</MarkdownBody>)}
    {image && <ImageGalleryModal items={[image]} initialIndex={0} open returnFocusRef={trigger}
      onOpenChange={open => { if (!open) setImage(null); }} />}
  </>;
}

export const QuestionResponseSummary = memo(function QuestionResponseSummary({
  questionSet,
  response,
  onAccent = false,
}: {
  questionSet: PaperclipQuestionSet;
  response: PaperclipQuestionResponse;
  onAccent?: boolean;
}) {
  return (
    <dl className={cn("grid grid-cols-1 gap-2 text-sm wrap-anywhere", ANALYTICS_MASK_CLASS)}>
      {questionSet.questions.map((question) => {
        const answer = response.answers[question.id];
        const selectedLabels = (answer?.selectedOptionIds ?? []).map(
          (optionId) =>
            question.options?.find((option) => option.id === optionId)?.label ??
            optionId,
        );
        return (
          <div key={question.id}>
            <dt>
              {question.header ? (
                <span className={cn("block text-xs font-medium", !onAccent && "text-muted-foreground")}>
                  {question.header}
                </span>
              ) : null}
              <div className="block text-sm">
                <MarkdownBody
                  className={cn("tc-question-markdown", onAccent && "paperclip-markdown-on-accent")}
                  mediaMode="render"
                  linkIssueReferences={true}
                >
                  {question.prompt}
                </MarkdownBody>
              </div>
            </dt>
            <dd className="mt-0.5">
              <QuestionAnswerValue onAccent={onAccent} choices={selectedLabels} written={answer?.text ?? answer?.customText} plain={hasTextConstraints(question)} />
            </dd>
          </div>
        );
      })}
    </dl>
  );
});
