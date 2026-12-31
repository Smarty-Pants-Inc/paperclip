import { createContext, useContext } from "react";

/** The drawing's word for a secret is "key". Only the Float "Keys" page says it; everywhere else keeps today's words. */
export type Say = (text: string) => string;

export const todaysWords: Say = (text) => text;

/** Each key also has a name that agents and scripts use. Today that one is called "Key"; beside "keys" it is the "ID". */
const PHRASES: Record<string, string> = {
  "New secret": "Add a key",
  "New secret here": "Add a key here",
  Key: "ID",
  "Copy key": "Copy ID",
  "Secret key copied": "ID copied",
};

export const keyWords: Say = (text) =>
  PHRASES[text] ??
  text
    .replace(/secret's key\b/g, "key's ID")
    .replace(/\bsecret(s?)\b/g, "key$1")
    .replace(/\bSecret(s?)\b(?! Manager)/g, "Key$1");

export const KeyWords = createContext<Say>(todaysWords);
export const useKeyWords = () => useContext(KeyWords);
