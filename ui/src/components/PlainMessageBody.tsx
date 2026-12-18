import { Fragment, type ReactNode } from "react";
import { cn } from "../lib/utils";
import { parseMentionChipHref } from "../lib/mention-chips";
import { imageSyntax, mentionSyntax, plainTextLines, plainTextLinks } from "../lib/plain-text-syntax";
import { safeNavigableUrl } from "../lib/safe-url";
import { MentionChipLink } from "./MarkdownBody";

// A navigable address isn't necessarily safe to fetch just by displaying a message.
function localImageUrl(src: string) {
  const url = safeNavigableUrl(src);
  return url && typeof window !== "undefined" && new URL(url, document.baseURI).origin === window.location.origin
    ? url : null;
}

function imageLabel(alt: string) {
  return alt.replace(/\\([[\]])/g, "$1");
}

/**
 * A message stored in plain format, shown exactly as typed: no Markdown, line
 * breaks kept. Web addresses are clickable. Mentions and local images use
 * the composer's syntax; remote images stay literal for every viewer.
 */
export function PlainMessageBody({ children: text, className, renderThumbnails, onImageClick }: {
  children: string;
  className?: string;
  /** A queued preview shows local images outside the text clamp and leaves other image syntax literal. */
  renderThumbnails?: (images: { url: string; name: string }[]) => ReactNode;
  onImageClick?: (src: string, image: HTMLImageElement) => void;
}) {
  let lines = plainTextLines(text);
  const thumbnails = renderThumbnails ? new Map<string, string>() : null;
  if (thumbnails) {
    lines = lines.map(line => line.filter(segment => {
      if (segment.kind !== "image") return true;
      const url = localImageUrl(segment.src);
      if (!url) return true;
      thumbnails.set(url, imageLabel(segment.alt));
      return false;
    }));
    // The composer separates the attached files from the message by a blank line.
    while (thumbnails.size && lines.length && !lines.at(-1)?.length) lines.pop();
  }
  const body = (
    <div
      data-body-format="plain"
      className={cn("paperclip-markdown min-w-0 max-w-full whitespace-pre-wrap break-words", className)}
    >
      {lines.map((segments, lineIndex) => (
        <Fragment key={lineIndex}>
          {lineIndex > 0 ? "\n" : null}
          {segments.map((segment, index) => {
            if (segment.kind === "mention") {
              const mention = parseMentionChipHref(segment.href);
              return mention
                ? <MentionChipLink key={index} mention={mention} sourceHref={segment.href}>{segment.label}</MentionChipLink>
                : <Fragment key={index}>{mentionSyntax(segment.label, segment.href)}</Fragment>;
            }
            if (segment.kind === "image") {
              const src = renderThumbnails ? null : localImageUrl(segment.src);
              if (!src) return <Fragment key={index}>{imageSyntax(segment.alt, segment.src, segment.title)}</Fragment>;
              const alt = imageLabel(segment.alt);
              return (
                <img
                  key={index}
                  src={src}
                  alt={alt}
                  title={segment.title}
                  className={cn("inline-block max-w-full align-bottom", onImageClick && "cursor-pointer")}
                  role={onImageClick ? "button" : undefined}
                  tabIndex={onImageClick ? 0 : undefined}
                  aria-label={onImageClick ? `Open image: ${alt || "Untitled image"}` : undefined}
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
  if (!renderThumbnails || !thumbnails?.size) return body;
  return <>{lines.length ? body : null}{renderThumbnails(Array.from(thumbnails, ([url, name]) => ({ url, name })))}</>;
}
