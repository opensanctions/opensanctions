import type { SourceStatus as Status } from '@/lib/plan/schemas'

/** The text colour of each source status. */
export const STATUS_TEXT: Record<Status, string> = {
  live: 'text-success',
  pending: 'text-warning',
  untracked: 'text-info',
  deprecated: 'text-danger',
  closed: 'text-body-secondary',
}

/** The tint of a table row for a source of each status, where the mix of statuses is what the table shows. */
export const STATUS_ROW: Record<Status, string> = {
  live: 'table-success',
  pending: 'table-warning',
  untracked: 'table-info',
  deprecated: 'table-danger',
  closed: 'table-light',
}

/** Show a source's status as a word in the status's colour. */
export default function SourceStatus({ status }: { status: Status }) {
  return <span className={`fw-semibold ${STATUS_TEXT[status]}`}>{status}</span>
}
