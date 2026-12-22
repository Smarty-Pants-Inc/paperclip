import { Fragment, useMemo, type ReactNode } from "react";
import { cn } from "../lib/utils";
import { useOptionalCompany } from "../context/CompanyContext";
import { imageSyntax, mentionSyntax, parsePlainMentionHref, plainTextLines, plainTextLinks } from "../lib/plain-text-syntax";
import { parseIssueReferenceFromHref, splitIssueReferencesInText } from "../lib/issue-reference";
import { localImageUrl, safeNavigableUrl } from "../lib/safe-url";
import { MarkdownIssueLink, MentionChipLink } from "./MarkdownBody";
import { SidebarDocumentLink } from "./SidebarDocumentLink";
import { splitPlainMessage } from "./task-chat/task-chat-attachments";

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
  const company = useOptionalCompany();
  const companies = company?.companies;
  const knownPrefixesKey = companies?.length
    ? companies.map((prefix) => prefix.issuePrefix).join("\0")
    : "";
  const knownPrefixSet = useMemo(
    () => (knownPrefixesKey
      ? new Set(knownPrefixesKey.split("\0").map((prefix) => prefix.toUpperCase()))
      : undefined),
    [knownPrefixesKey],
  );
  const renderText = (value: string, keyPrefix: string) => plainTextLinks(value).map((part, partIndex) => {
    const key = `${keyPrefix}-${partIndex}`;
    return part.url && safeNavigableUrl(part.url)
      ? <a key={key} href={part.url} target="_blank" rel="noopener noreferrer">{part.text}</a>
      : <Fragment key={key}>{part.text}</Fragment>;
  });
  // Uploads are appended after the user's text, even when it ends inside an unfinished code fence.
  const preview = renderThumbnails ? splitPlainMessage(text, { keepFileLinks: true }) : null;
  let lines = plainTextLines(preview?.text ?? text);
  const thumbnails = preview ? new Map<string, string>() : null;
  if (preview && thumbnails) {
    lines = lines.map(line => line.filter(segment => {
      if (segment.kind !== "image") return true;
      const url = localImageUrl(segment.src);
      if (!url) return true;
      thumbnails.set(url, imageLabel(segment.alt));
      return false;
    }));
    for (const image of preview.images) thumbnails.set(image.url, image.name);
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
            if (segment.kind === "document") {
              const href = segment.href.startsWith("#")
                ? segment.href
                : parseIssueReferenceFromHref(segment.href)?.href ?? segment.href;
              return (
                <SidebarDocumentLink key={index} href={href} variant="inline">
                  <span className="underline underline-offset-4">{segment.label}</span>
                </SidebarDocumentLink>
              );
            }
            if (segment.kind === "mention") {
              const mention = parsePlainMentionHref(segment.href);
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
            const parts = splitIssueReferencesInText(segment.text, knownPrefixSet);
            if (!parts) return renderText(segment.text, `${index}`);
            return parts.flatMap((part, partIndex) => part.kind === "issue"
              ? [<MarkdownIssueLink key={`${index}-${partIndex}`} issuePathId={part.issuePathId} href={part.href}>{part.value}</MarkdownIssueLink>]
              : renderText(part.value, `${index}-${partIndex}`));
          })}
        </Fragment>
      ))}
    </div>
  );
  if (!renderThumbnails || !thumbnails?.size) return body;
  return <>{lines.length ? body : null}{renderThumbnails(Array.from(thumbnails, ([url, name]) => ({ url, name })))}</>;
}
