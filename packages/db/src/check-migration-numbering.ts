import { readdir, readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

const migrationsDir = fileURLToPath(new URL("./migrations", import.meta.url));
const journalPath = fileURLToPath(new URL("./migrations/meta/_journal.json", import.meta.url));

type JournalEntry = {
  idx?: number;
  tag?: string;
  when?: number;
};

type JournalFile = {
  entries?: JournalEntry[];
};

// The checked-in journal has 20 historical `when` inversions through idx 512.
// Leave those entries untouched, and require every later entry to increase
// strictly so Drizzle's migrator never skips it on a database that applied an
// earlier migration.
const LEGACY_JOURNAL_MAX_IDX = 512;

function journalEntryLabel(entry: JournalEntry, position: number): string {
  const tag = typeof entry.tag === "string" && entry.tag.length > 0 ? entry.tag : `(missing tag at position ${position})`;
  return typeof entry.idx === "number"
    ? `idx ${entry.idx} (${tag})`
    : `entry at position ${position} (${tag})`;
}

function ensureIncreasingJournalWhen(entries: JournalEntry[]) {
  let maxWhen: number | null = null;
  let maxEntry: JournalEntry | null = null;
  let maxPosition = -1;

  for (let position = 0; position < entries.length; position += 1) {
    const entry = entries[position];
    const label = journalEntryLabel(entry, position);
    if (typeof entry.when !== "number" || !Number.isFinite(entry.when)) {
      throw new Error(`Migration journal ${label} is missing a numeric when value`);
    }

    const checked = typeof entry.idx !== "number" || entry.idx > LEGACY_JOURNAL_MAX_IDX;
    if (checked && maxWhen !== null && maxEntry !== null && entry.when <= maxWhen) {
      throw new Error(
        `Migration journal "when" values must rise with the migration index: ${journalEntryLabel(maxEntry, maxPosition)} has when ${maxWhen}, but later ${label} has when ${entry.when}`,
      );
    }

    if (maxWhen === null || entry.when > maxWhen) {
      maxWhen = entry.when;
      maxEntry = entry;
      maxPosition = position;
    }
  }
}

function migrationNumber(value: string): string | null {
  const match = value.match(/^(\d{4})_/);
  return match ? match[1] : null;
}

function ensureNoDuplicates(values: string[], label: string) {
  const seen = new Map<string, string>();

  for (const value of values) {
    const number = migrationNumber(value);
    if (!number) {
      throw new Error(`${label} entry does not start with a 4-digit migration number: ${value}`);
    }
    const existing = seen.get(number);
    if (existing) {
      throw new Error(`Duplicate migration number ${number} in ${label}: ${existing}, ${value}`);
    }
    seen.set(number, value);
  }
}

function ensureStrictlyOrdered(values: string[], label: string) {
  const sorted = [...values].sort();
  for (let index = 0; index < values.length; index += 1) {
    if (values[index] !== sorted[index]) {
      throw new Error(
        `${label} are out of order at position ${index}: expected ${sorted[index]}, found ${values[index]}`,
      );
    }
  }
}

function ensureJournalMatchesFiles(migrationFiles: string[], journalTags: string[]) {
  const journalFiles = journalTags.map((tag) => `${tag}.sql`);

  if (journalFiles.length !== migrationFiles.length) {
    throw new Error(
      `Migration journal/file count mismatch: journal has ${journalFiles.length}, files have ${migrationFiles.length}`,
    );
  }

  for (let index = 0; index < migrationFiles.length; index += 1) {
    const migrationFile = migrationFiles[index];
    const journalFile = journalFiles[index];
    if (migrationFile !== journalFile) {
      throw new Error(
        `Migration journal/file order mismatch at position ${index}: journal has ${journalFile}, files have ${migrationFile}`,
      );
    }
  }
}

async function main() {
  const migrationFiles = (await readdir(migrationsDir))
    .filter((entry) => entry.endsWith(".sql"))
    .sort();

  ensureNoDuplicates(migrationFiles, "migration files");
  ensureStrictlyOrdered(migrationFiles, "migration files");

  const rawJournal = await readFile(journalPath, "utf8");
  const journal = JSON.parse(rawJournal) as JournalFile;
  const journalEntries = journal.entries ?? [];
  const journalTags = journalEntries
    .map((entry, index) => {
      if (typeof entry.tag !== "string" || entry.tag.length === 0) {
        throw new Error(`Migration journal entry ${index} is missing a tag`);
      }
      return entry.tag;
    });

  ensureNoDuplicates(journalTags, "migration journal");
  ensureStrictlyOrdered(journalTags, "migration journal");
  ensureJournalMatchesFiles(migrationFiles, journalTags);
  ensureIncreasingJournalWhen(journalEntries);
}

await main();
