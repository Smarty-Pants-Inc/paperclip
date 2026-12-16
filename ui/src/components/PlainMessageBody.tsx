import { Fragment } from "react";
import { cn } from "../lib/utils";
import { parseMentionChipHref } from "../lib/mention-chips";
import { imageSyntax, mentionSyntax, plainTextLines, plainTextLinks } from "../lib/plain-text-syntax";
import { safeNavigableUrl } from "../lib/safe-url";
import { MentionChipLink } from "./MarkdownBody";

/**
 * A message stored in plain format, shown exactly as typed: no Markdown, line
 * breaks kept. Web addresses are clickable, and mention and image syntax are
 * drawn as the plain-text composer draws them (both read the text with
 * `plainTextLines`).
 */
export function PlainMessageBody({ children: text, className, imageClassName, onImageClick }: {
  children: string;
  className?: string;
  /** Size of a drawn image (a compact preview draws thumbnails). */
  imageClassName?: string;
  onImageClick?: (src: string, image: HTMLImageElement) => void;
}) {
  return (
    <div
      data-body-format="plain"
      className={cn("paperclip-markdown min-w-0 max-w-full whitespace-pre-wrap break-words", className)}
    >
      {plainTextLines(text).map((segments, lineIndex) => (
        <Fragment key={lineIndex}>
          {lineIndex > 0 ? "\n" : null}
          {segments.map((segment, index) => {
            if (segment.kind === "mention") {
              const mention = parseMentionChipHref(segment.href);
              return mention
                ? <MentionChipLink key={index} mention={mention}>{segment.label}</MentionChipLink>
                : <Fragment key={index}>{mentionSyntax(segment.label, segment.href)}</Fragment>;
            }
            if (segment.kind === "image") {
              const src = safeNavigableUrl(segment.src);
              if (!src) return <Fragment key={index}>{imageSyntax(segment.alt, segment.src, segment.title)}</Fragment>;
              return (
                <img
                  key={index}
                  src={src}
                  alt={segment.alt}
                  title={segment.title}
                  className={cn("inline-block max-w-full align-bottom", imageClassName, onImageClick && "cursor-pointer")}
                  role={onImageClick ? "button" : undefined}
                  tabIndex={onImageClick ? 0 : undefined}
                  aria-label={onImageClick ? `Open image: ${segment.alt || "Untitled image"}` : undefined}
                  onClick={onImageClick ? (event) => {
                    event.preventDefault();
                    event.stopPropagation();
                    onImageClick(src, event.currentTarget);
                  } : undefined}
                  onKeyDown={onImageClick ? (event) => {
                    if (event.key !== "Enter" && event.key !== " ") return;
                    event.preventDefault();
                    event.stopPropagation();
                    onImageClick(src, event.currentTarget);
                  } : undefined}
                />
              );
            }
            return plainTextLinks(segment.text).map((part, partIndex) => part.url && safeNavigableUrl(part.url)
              ? <a key={`${index}-${partIndex}`} href={part.url} target="_blank" rel="noopener noreferrer">{part.text}</a>
              : <Fragment key={`${index}-${partIndex}`}>{part.text}</Fragment>);
          })}
        </Fragment>
      ))}
    </div>
  );
}
