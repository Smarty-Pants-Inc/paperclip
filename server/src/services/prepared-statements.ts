import { Param, sql, type DriverValueEncoder } from "drizzle-orm";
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
