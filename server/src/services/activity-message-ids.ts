type Details = Record<string, unknown> | null;

/** An activity's details without the id of the person's message behind an answer that their primary agent gave for them. */
export function withoutMessageId(details: Details): Details {
  if (!details || !("originCommentId" in details)) return details;
  const { originCommentId: _message, ...shown } = details;
  return shown;
}
