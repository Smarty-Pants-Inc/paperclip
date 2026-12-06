import { Param, Placeholder, SQL, StringChunk, is, sql, type DriverValueEncoder, type SQLChunk } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import type { Db } from "@paperclipai/db";

/** A root client or one of its transactions. A statement prepared on a
 * transaction lives only as long as that transaction does. */
type Client = Db | Parameters<Parameters<Db["transaction"]>[0]>[0];

export function preparedStatements<Shape extends string, Statement, Database extends Client = Db>(
  prepare: (db: Database, shape: Shape) => Statement,
) {
  const statements = new WeakMap<Database, Map<Shape, Statement>>();
  return (db: Database, shape: Shape): Statement => {
    let shapes = statements.get(db);
    if (!shapes) statements.set(db, shapes = new Map());
    let statement = shapes.get(shape);
    if (!statement) shapes.set(shape, statement = prepare(db, shape));
    return statement;
  };
}

export function preparedStatement<Statement, Database extends Client = Db>(prepare: (db: Database) => Statement) {
  const statements = new WeakMap<Database, Statement>();
  return (db: Database): Statement => {
    let statement = statements.get(db);
    if (!statement) statements.set(db, statement = prepare(db));
    return statement;
  };
}

export function columnPlaceholder(name: string, column: DriverValueEncoder<unknown, unknown>): Param {
  return new Param(sql.placeholder(name), column);
}

/** Writes each bound value's place as a mark that SQL text can never hold. */
class ConstantSqlDialect extends PgDialect {
  override escapeParam(num: number): string {
    return `\u0000${num}\u0000`;
  }
}

const constantSqlDialect = new ConstantSqlDialect();
const constantSqlFragments = new WeakMap<object, { readonly fragment: SQL | undefined }>();

/**
 * A SQL condition that reads no per-call value, written out one time.
 *
 * Drizzle walks every nested chunk of a condition again each time a query
 * that uses it is built. A large condition made only of columns, tables and
 * fixed values gives the same text and the same bound values on every walk.
 * This keeps that result as one flat fragment: the text between bound values
 * as single strings, and each bound value as the driver value Drizzle bound
 * before. A query built with it has the same SQL text and parameters.
 *
 * `owner` is the function that returns the condition. Use this only when
 * `build` reads nothing that can differ between calls, and never change the
 * returned fragment (`mapWith`, `inlineParams`): every caller shares it.
 */
export function constantSql<Fragment extends SQL | undefined>(owner: object, build: () => Fragment): Fragment {
  let entry = constantSqlFragments.get(owner);
  if (!entry) {
    const source = build();
    entry = { fragment: source === undefined ? undefined : flattenConstantSql(source) };
    constantSqlFragments.set(owner, entry);
  }
  return entry.fragment as Fragment;
}

function flattenConstantSql(source: SQL): SQL {
  const query = constantSqlDialect.sqlToQuery(source);
  const parts = query.sql.split(/\u0000(\d+)\u0000/);
  const chunks: SQLChunk[] = [];
  for (let index = 0; index < parts.length; index += 1) {
    if (index % 2 === 0) {
      if (parts[index]!.includes("\u0000")) throw new Error("constantSql: the condition's text holds a NUL character");
      if (parts[index] !== "") chunks.push(new StringChunk(parts[index]!));
      continue;
    }
    const value = query.params[Number(parts[index])];
    chunks.push(is(value, Placeholder) ? value : new Param(value));
  }
  if ((parts.length - 1) / 2 !== query.params.length) throw new Error("constantSql: bound values and their places differ");
  return new SQL(chunks);
}
