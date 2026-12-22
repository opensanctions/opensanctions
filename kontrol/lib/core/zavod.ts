import { Kysely, PostgresDialect } from 'kysely'
import type { ColumnType, Generated } from 'kysely'
import { Pool, types } from 'pg'

import { UnavailableError } from './errors.ts'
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

export interface ZavodDatabase {
  position: PositionTable
}

/**
 * The columns kontrol expects of each of zavod's tables it uses. zavod owns that schema and may change it, so a
 * difference in either direction stops the area rather than letting a copied row lose a column.
 */
const EXPECTED: Record<keyof ZavodDatabase, string[]> = {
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
}

const TIMESTAMP = types.builtins.TIMESTAMP

// zavod writes naive UTC times; pg would read them in the server's own zone.
const utcTypes = {
  getTypeParser: ((oid: number, format?: 'text' | 'binary') =>
    oid === TIMESTAMP && format !== 'binary'
      ? (value: string) => new Date(`${value.replace(' ', 'T')}Z`)
      : types.getTypeParser(oid, format as 'text')) as typeof types.getTypeParser,
}

let db: Kysely<ZavodDatabase> | null = null
let checked: Kysely<ZavodDatabase> | null = null

async function checkColumns(zavod: Kysely<ZavodDatabase>): Promise<void> {
  let rows: { table_name: string; column_name: string }[]
  try {
    rows = await (zavod as Kysely<any>)
      .selectFrom('information_schema.columns')
      .select(['table_name', 'column_name'])
      .where('table_schema', '=', 'public')
      .where('table_name', 'in', Object.keys(EXPECTED))
      .execute()
  } catch (error) {
    throw new UnavailableError(`zavod's database cannot be reached: ${error instanceof Error ? error.message : error}`)
  }
  for (const [table, expected] of Object.entries(EXPECTED)) {
    const found = rows.filter((row) => row.table_name === table).map((row) => row.column_name)
    const missing = expected.filter((column) => !found.includes(column))
    const unknown = found.filter((column) => !expected.includes(column))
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
  checked = null
  await open?.destroy()
}

/**
 * Open zavod's database, where positions and reviews live, checking on first use that its tables have the columns
 * kontrol expects.
 *
 * Throws `UnavailableError` when the database is not configured, cannot be reached or has changed shape, so only
 * the areas that need it fail.
 */
export async function getZavodDb(): Promise<Kysely<ZavodDatabase>> {
  if (checked) return checked
  const uri = zavodDatabaseUri()
  if (!uri) throw new UnavailableError("zavod's database is not configured: set ZAVOD_DATABASE_URI")
  if (!db) {
    db = new Kysely<ZavodDatabase>({
      dialect: new PostgresDialect({ pool: new Pool({ connectionString: uri, max: 5, types: utcTypes }) }),
      log: ['error'],
    })
  }
  await checkColumns(db)
  checked = db
  return checked
}
