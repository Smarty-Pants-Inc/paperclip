import type { Company } from "@/api/person-links";

const longest = 100, longestPrefix = 24;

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
 * The companies of one server, all with a mark as soon as two of them read the same. With only those two marked, a third
 * one could be named like a marked one. The server they are on decides that from the whole list, so the mark also stays
 * when just one of them is taken to the other server.
 *
 * The mark is the prefix, which no other company of that server has. A line doesn't show all of a long one, and then only
 * the number of the company in this list makes sure that no two marks are equal.
 */
export function marked(companies: Company[]): Company[] {
  // An accent can be stored in two ways that look the same.
  const same = new Set(companies.map(({ name }) => foreignText(name).normalize("NFC"))).size < companies.length;
  return companies.map(({ id, name, prefix = "" }, n) => {
    const shown = [...foreignText(prefix)].slice(0, longestPrefix).join("");
    return { id, name, ...(same && { prefix: shown === prefix ? prefix : shown + "… no. " + (n + 1) }) };
  });
}
export const companyMark = ({ prefix }: Company) => prefix ? " (" + foreignText(prefix) + ")" : "";

/**
 * The class for a line with such a text: when it wraps, what follows is set in, so it never looks like a line of its own. A
 * long word breaks too. Otherwise it makes the page wider than a phone, and there nobody can press Link then.
 */
export const wrapped = "wrap-anywhere pl-5 -indent-5";
