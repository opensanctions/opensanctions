import { Kysely, PostgresDialect } from 'kysely'
import type { ColumnType, Generated, RawBuilder, Selectable } from 'kysely'
import { Pool, types } from 'pg'

import { DATABASE_URL } from './settings.ts'

// Keep `date` columns as `YYYY-MM-DD` strings; pg would turn them into Dates at local midnight.
types.setTypeParser(types.builtins.DATE, (value) => value)

type CreatedAt = ColumnType<Date, Date | string | undefined, never>

export type SourceStatus = 'live' | 'deprecated' | 'pending' | 'closed' | 'untracked'

export type AccountKind = 'user' | 'job'

export interface AccountTable {
  id: Generated<number>
  kind: AccountKind
  /** Who the account is: a user's email to begin with, a job's name. Shown wherever an author is named. */
  name: string
  /** Users only; what an IAP sign-in is matched on. */
  email: string | null
  /** SHA-256 hex digest of the API secret, never the secret. */
  secret: string | null
  roles: string[]
  disabled: Generated<boolean>
  created_at: CreatedAt
  updated_at: ColumnType<Date, Date | RawBuilder<Date> | undefined, Date | RawBuilder<Date>>
  /** Users only: when they last came through IAP. */
  signed_in_at: ColumnType<Date | null, Date | RawBuilder<Date> | null | undefined, Date | RawBuilder<Date> | null>
}

/** An account as operations see it, without the digest of its secret. */
export type Account = Omit<Selectable<AccountTable>, 'secret'>

export interface SourceTable {
  id: Generated<number>
  name: string
  stub: Generated<boolean>
  status: Generated<SourceStatus>
  created_at: CreatedAt
  created_by: number
  search_text: Generated<string>
  search_terms: ColumnType<string, never, never>
  merged_into: number | null
  merged_by: number | null
  merged_at: Date | null
}

export interface DatasetTable {
  name: string
  title: string
  publisher_name: string | null
  publisher_country: string | null
  publisher_url: string | null
  publisher_acronym: string | null
  url: string | null
  deprecated: boolean
  published_on: string | null
  first_seen_at: CreatedAt
  last_seen_at: Date
}

/** Planning's record of which source a dataset belongs to; the dataset is named, not referenced. */
export interface PlanDatasetLinkTable {
  dataset: string
  source_id: number
  linked_by: number | null
  linked_at: Date | null
}

export interface IssueTable {
  number: number
  title: string
  state: string
  labels: string[]
  body: string | null
  github_created_at: Date
  github_updated_at: Date
  closed_at: Date | null
  last_seen_at: Date
  source_id: number | null
  linked_by: number | null
  linked_at: Date | null
}

export interface SignalTable {
  id: Generated<number>
  source_id: number
  hubspot_company_id: string
  note: string | null
  url: string | null
  requested_on: ColumnType<string, string | undefined, string>
  created_by: number
  created_at: CreatedAt
  updated_by: number | null
  updated_at: Date | null
}

export interface CompanyTable {
  hubspot_id: string
  name: string | null
  domain: string | null
  fetched_at: Date
}

export interface TerritoryTable {
  source_id: number
  code: string
  created_by: number
  created_at: CreatedAt
}

export interface AliasTable {
  id: Generated<number>
  source_id: number
  alias: string
  created_by: number
  created_at: CreatedAt
}

export const EVENT_KINDS = [
  'created',
  'renamed',
  'confirmed',
  'merged_in',
  'merged_away',
  'dataset_linked',
  'dataset_unlinked',
  'issue_linked',
  'issue_unlinked',
  'signal_added',
  'signal_moved_in',
  'signal_moved_out',
  'signal_removed',
  'signal_changed',
  'alias_added',
  'alias_removed',
  'territory_added',
  'territory_removed',
  'status_changed',
] as const
export type EventKind = (typeof EVENT_KINDS)[number]

export interface EventTable {
  id: Generated<number>
  source_id: number
  kind: EventKind
  actor: number | null
  at: CreatedAt
  detail: ColumnType<Record<string, unknown>, string, never>
}

export interface Database {
  account: AccountTable
  dataset: DatasetTable
  plan_source: SourceTable
  plan_dataset_link: PlanDatasetLinkTable
  plan_issue: IssueTable
  plan_signal: SignalTable
  plan_company: CompanyTable
  plan_territory: TerritoryTable
  plan_alias: AliasTable
  plan_event: EventTable
}

let db: Kysely<Database> | null = null

export function getDb(): Kysely<Database> {
  if (!db) {
    db = new Kysely<Database>({
      dialect: new PostgresDialect({
        pool: new Pool({ connectionString: DATABASE_URL, max: 10 }),
      }),
      log: ['error'],
    })
  }
  return db
}
