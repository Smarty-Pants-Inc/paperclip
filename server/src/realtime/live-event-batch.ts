import { isUuidLike } from "@paperclipai/shared";
import type { LiveEventEntry } from "./live-event-source-rows.js";

const MAX_ITEM_BYTES = 7_000;
const MAX_ITEMS = 32;
const WIRE_VERSION = 1;
const itemBaseBytes = Buffer.byteLength(JSON.stringify(JSON.stringify([
  WIRE_VERSION, "0".repeat(36), Number.MAX_SAFE_INTEGER, MAX_ITEMS - 1, MAX_ITEMS, [],
])));

export function isPositiveInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0;
}

function encode(value: unknown) {
  const json = JSON.stringify(value);
  return { json, bytes: Buffer.byteLength(JSON.stringify(json)) - 2 };
}

type EncodedItem = ReturnType<typeof encode>;
export type EncodedLiveEvent = { parts: EncodedItem[]; bytes: number };
export const liveEventGap = encodeLiveEvent(["g"])!;

export function encodeLiveEvent(entry: LiveEventEntry, onTooLarge?: (bytes: number) => void): EncodedLiveEvent | undefined {
  const one = encode(entry);
  if (one.bytes + itemBaseBytes <= MAX_ITEM_BYTES) return { parts: [one], bytes: one.bytes };

  const parts: EncodedItem[] = [];
  let bytes = 0;
  for (let offset = 0; offset < one.json.length;) {
    if (parts.length === MAX_ITEMS) {
      onTooLarge?.(one.bytes);
      return undefined;
    }
    let left = offset + 1;
    let right = Math.min(one.json.length, offset + MAX_ITEM_BYTES);
    let end = offset;
    while (left <= right) {
      const middle = (left + right) >>> 1;
      const part = encode(["s", parts.length, false, one.json.slice(offset, middle)]);
      if (part.bytes + itemBaseBytes <= MAX_ITEM_BYTES) {
        end = middle;
        left = middle + 1;
      } else right = middle - 1;
    }
    const part = encode(["s", parts.length, end === one.json.length, one.json.slice(offset, end)]);
    parts.push(part);
    bytes += part.bytes;
    offset = end;
  }
  return { parts, bytes };
}

export function packLiveEventBatch(publisher: string, sequence: number, queue: readonly EncodedLiveEvent[]) {
  const items: EncodedItem[][] = [];
  let length = 0;
  let bytes = 0;
  let tailBytes = itemBaseBytes;
  for (const event of queue) {
    if (event.parts.length > 1) {
      if (items.length + event.parts.length > MAX_ITEMS) break;
      for (const part of event.parts) items.push([part]);
      tailBytes = itemBaseBytes + event.parts.at(-1)!.bytes;
    } else {
      const part = event.parts[0]!;
      const tail = items.at(-1);
      if (tail && tailBytes + 1 + part.bytes <= MAX_ITEM_BYTES) {
        tail.push(part);
        tailBytes += 1 + part.bytes;
      } else {
        if (items.length === MAX_ITEMS) break;
        items.push([part]);
        tailBytes = itemBaseBytes + part.bytes;
      }
    }
    length++;
    bytes += event.bytes;
  }
  return {
    length, bytes,
    packets: items.map((item, index) =>
      `[${WIRE_VERSION},"${publisher}",${sequence},${index},${items.length},[${item.map(part => part.json).join(",")}]]`),
  };
}

export function readLiveEventPacket(payload: string) {
  const value: unknown = JSON.parse(payload);
  if (!Array.isArray(value) || value.length !== 6) throw new Error("Invalid live event packet");
  const [version, publisher, sequence, index, count, entries] = value as unknown[];
  if (version !== WIRE_VERSION || typeof publisher !== "string" || !isUuidLike(publisher)
    || !isPositiveInteger(sequence) || !isPositiveInteger(count) || count > MAX_ITEMS
    || typeof index !== "number" || !Number.isInteger(index) || index < 0 || index >= count
    || !Array.isArray(entries) || !entries.length) throw new Error("Invalid live event packet");
  return { publisher, sequence, index, count, entries: entries as unknown[] };
}

export function* unpackLiveEventEntries(items: readonly unknown[][]): Generator<unknown> {
  let fragments: string[] = [];
  for (const entries of items) {
    for (const entry of entries) {
      if (Array.isArray(entry) && entry[0] === "s") {
        const [, index, last, fragment] = entry as unknown[];
        if (index !== fragments.length || typeof last !== "boolean" || typeof fragment !== "string") {
          throw new Error("Invalid live event fragment");
        }
        fragments.push(fragment);
        if (last) {
          yield JSON.parse(fragments.join("")) as unknown;
          fragments = [];
        }
      } else {
        if (fragments.length) throw new Error("Missing live event fragment");
        yield entry;
      }
    }
  }
  if (fragments.length) throw new Error("Missing live event fragment");
}
