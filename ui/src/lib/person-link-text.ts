import type { Company } from "@/api/person-links";

const longest = 100;

/**
 * A name or an address from another server, as a short part of the line that it belongs to. Each run of blank characters
 * becomes one space. Characters that control the text, turn its direction or show nothing are left out, and so are more
 * than four marks on one letter. What is kept stays as the other server wrote it.
 */
export function foreignText(text: unknown) {
  const characters = [...String(text ?? "")
    .replace(/[\s\u0085\u115f\u1160\u2800\u3164\uffa0][\s\u2800\p{Cc}\p{Default_Ignorable_Code_Point}]*/gu, " ")
    .replace(/[\p{Cc}\p{Cs}\p{Bidi_Control}\u00ad\u180e\u200b\u2060-\u206f\ufff9-\ufffb]/gu, "")
    .replace(/(\p{Mn}{4})\p{Mn}+/gu, "$1")
    .trim()];
  return characters.length > longest ? characters.slice(0, longest).join("") + "…" : characters.join("");
}

/**
 * The companies of one server, each with its prefix only where another one reads the same. The server they are on decides
 * that from the whole list, so the mark also stays when just one of the two is taken to the other server.
 */
export const marked = (companies: Company[]): Company[] => companies.map(({ id, name, prefix }) => ({
  id, name, ...(companies.some(other => other.id !== id && foreignText(other.name) === foreignText(name)) && { prefix }),
}));
export const companyMark = ({ prefix }: Company) => prefix ? " (" + foreignText(prefix) + ")" : "";

/** The class for a line with such a text: when it wraps, what follows is set in, so it never looks like a line of its own. */
export const wrapped = "break-words pl-5 -indent-5";
