import { Kysely, PostgresDialect } from 'kysely'
import type { ColumnType, Generated } from 'kysely'
import { Pool, types } from 'pg'

import { UnavailableError } from './errors.ts'
import type { Judgement } from './nomenklatura.ts'
import { zavodDatabaseUri } from './settings.ts'

/** A JSON list as zavod stores it: read as a list, written as its JSON text. */
type JsonList = ColumnType<string[], string, string>
/** A time zavod stores without a zone, in UTC. Written by the database's clock, never from a JS date. */
type UtcTime = ColumnType<Date, never, never>

export interface PositionTable {
  id: Generated<number>
  entity_id: string
  caption: string
  countries: JsonList
  subnational_areas: ColumnType<string[] | null, string | null, string | null>
  is_pep: boolean | null
  topics: JsonList
  dataset: string
  created_at: UtcTime
  last_seen: ColumnType<Date | null, never, never>
  modified_at: ColumnType<Date | null, never, never>
  modified_by: string | null
  deleted_at: ColumnType<Date | null, never, never>
}

/** A JSON value as zavod stores it: read as a value, written as its JSON text. */
type Json = ColumnType<unknown, string, string>

export interface ReviewTable {
  id: Generated<number>
  key: string
  dataset: string
  extraction_schema: Json
  source_value: string | null
  source_mime_type: string | null
  source_label: string | null
  source_url: string | null
  accepted: boolean
  crawler_version: number
  original_extraction: Json
  origin: string
  extracted_data: Json
  last_seen_version: string
  modified_at: UtcTime
  modified_by: string
  deleted_at: ColumnType<Date | null, never, never>
}

export interface ReviewEntityTable {
  dataset: string
  review_key: string
  entity_id: string
  last_seen_version: string
}

/** A column of a table kontrol only reads: a write to it does not compile. */
type ReadOnly<T> = ColumnType<T, never, never>

/** nomenklatura's table of resolver decisions: one row per judged pair of IDs, live while `deleted_at` is null. */
export interface ResolverTable {
  id: ReadOnly<number>
  /** The larger ID of the pair by nomenklatura's ordering; the pair itself has no direction. */
  target: ReadOnly<string>
  source: ReadOnly<string>
  judgement: ReadOnly<Judgement>
  /** A matcher's score, only on `no_judgement` rows. */
  score: ReadOnly<number | null>
  user: ReadOnly<string>
  /** An ISO time in UTC kept as text: compared and sorted as text, never parsed. */
  created_at: ReadOnly<string>
  /** As `created_at`; set when the row was superseded or removed. */
  deleted_at: ReadOnly<string | null>
}

/** nomenklatura's table of statements: one row per value of one property of one source record. */
export interface StatementTable {
  id: ReadOnly<string>
  entity_id: ReadOnly<string>
  /** The cluster's canonical ID when the dataset was last loaded, which the resolver may have changed since. */
  canonical_id: ReadOnly<string>
  prop: ReadOnly<string>
  prop_type: ReadOnly<string>
  schema: ReadOnly<string>
  value: ReadOnly<string>
  /** The value as the source wrote it, when cleaning changed it. */
  original_value: ReadOnly<string | null>
  dataset: ReadOnly<string | null>
  origin: ReadOnly<string | null>
  lang: ReadOnly<string | null>
  external: ReadOnly<boolean>
  first_seen: ReadOnly<Date | null>
  last_seen: ReadOnly<Date | null>
}

export interface ZavodDatabase {
  position: PositionTable
  review: ReviewTable
  review_entity: ReviewEntityTable
  resolver: ResolverTable
  statement: StatementTable
}

export type ZavodTable = keyof ZavodDatabase

/**
 * The columns kontrol expects of each of zavod's tables it uses. zavod owns that schema and may change it, so a
 * difference in either direction stops the area rather than letting a copied row lose a column.
 */
const EXPECTED: Record<ZavodTable, string[]> = {
  position: [
    'id',
    'entity_id',
    'caption',
    'countries',
    'subnational_areas',
    'is_pep',
    'topics',
    'dataset',
    'created_at',
    'last_seen',
    'modified_at',
    'modified_by',
    'deleted_at',
  ],
  review: [
    'id',
    'key',
    'dataset',
    'extraction_schema',
    'source_value',
    'source_mime_type',
    'source_label',
    'source_url',
    'accepted',
    'crawler_version',
    'original_extraction',
    'origin',
    'extracted_data',
    'last_seen_version',
    'modified_at',
    'modified_by',
    'deleted_at',
  ],
  review_entity: ['dataset', 'review_key', 'entity_id', 'last_seen_version'],
  resolver: ['id', 'target', 'source', 'judgement', 'score', 'user', 'created_at', 'deleted_at'],
  statement: [
    'id',
    'entity_id',
    'canonical_id',
    'prop',
    'prop_type',
    'schema',
    'value',
    'original_value',
    'dataset',
    'origin',
    'lang',
    'external',
    'first_seen',
    'last_seen',
  ],
}

// Tables kontrol never writes. No row of theirs is copied, so a column kontrol does not know is harmless.
const READ_ONLY = new Set<ZavodTable>(['resolver', 'statement'])

const TIMESTAMP = types.builtins.TIMESTAMP

// zavod writes naive UTC times; pg would read them in the server's own zone.
const utcTypes = {
  getTypeParser: ((oid: number, format?: 'text' | 'binary') =>
    oid === TIMESTAMP && format !== 'binary'
      ? (value: string) => new Date(`${value.replace(' ', 'T')}Z`)
      : types.getTypeParser(oid, format as 'text')) as typeof types.getTypeParser,
}

let db: Kysely<ZavodDatabase> | null = null
const checked = new Set<ZavodTable>()

async function checkColumns(zavod: Kysely<ZavodDatabase>, tables: ZavodTable[]): Promise<void> {
  let rows: { table_name: string; column_name: string }[]
  try {
    rows = await (zavod as Kysely<any>)
      .selectFrom('information_schema.columns')
      .select(['table_name', 'column_name'])
      .where('table_schema', '=', 'public')
      .where('table_name', 'in', tables)
      .execute()
  } catch (error) {
    throw new UnavailableError(`zavod's database cannot be reached: ${error instanceof Error ? error.message : error}`)
  }
  for (const table of tables) {
    const expected = EXPECTED[table]
    const found = rows.filter((row) => row.table_name === table).map((row) => row.column_name)
    if (found.length === 0) throw new UnavailableError(`zavod's table ${table} does not exist`)
    const missing = expected.filter((column) => !found.includes(column))
    const unknown = READ_ONLY.has(table) ? [] : found.filter((column) => !expected.includes(column))
    if (missing.length > 0 || unknown.length > 0) {
      const parts = [missing.length > 0 && `missing ${missing.join(', ')}`, unknown.length > 0 && `unknown ${unknown.join(', ')}`]
      throw new UnavailableError(
        `zavod's table ${table} is not as kontrol expects (${parts.filter(Boolean).join('; ')}); kontrol needs updating`,
      )
    }
  }
}

/** Close the connection to zavod's database; the next use opens and checks it again. */
export async function closeZavodDb(): Promise<void> {
  const open = db
  db = null
  checked.clear()
  await open?.destroy()
}

/**
 * Open zavod's database for the tables the caller uses, checking each on first use for the columns kontrol expects.
 *
 * Throws `UnavailableError` when the database is not configured, cannot be reached, or one of those tables is
 * absent or has changed shape. An area names only its own tables, so it does not fail for another's.
 */
export async function getZavodDb(...tables: [ZavodTable, ...ZavodTable[]]): Promise<Kysely<ZavodDatabase>> {
  const uri = zavodDatabaseUri()
  if (!uri) throw new UnavailableError("zavod's database is not configured: set ZAVOD_DATABASE_URI")
  if (!db) {
    db = new Kysely<ZavodDatabase>({
      dialect: new PostgresDialect({ pool: new Pool({ connectionString: uri, max: 5, types: utcTypes }) }),
      log: ['error'],
    })
  }
  const unchecked = tables.filter((table) => !checked.has(table))
  if (unchecked.length > 0) {
    await checkColumns(db, unchecked)
    for (const table of unchecked) checked.add(table)
  }
  return db
}

/**
 * Open zavod's database for a page, which shows why its area is unavailable instead of failing: the reason comes
 * back in place of the database.
 */
export async function zavodForPage(
  ...tables: [ZavodTable, ...ZavodTable[]]
): Promise<Kysely<ZavodDatabase> | UnavailableError> {
  try {
    return await getZavodDb(...tables)
  } catch (error) {
    if (error instanceof UnavailableError) return error
    throw error
  }
}
