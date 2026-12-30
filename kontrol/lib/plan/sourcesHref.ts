import { viewHref } from '../core/view.ts'
import type { SourceListQuery } from './schemas.ts'

export const SOURCE_SORTS = [
  'name',
  '-name',
  'signals',
  '-signals',
  'published',
  '-published',
  'updated',
  '-updated',
] as const
export type SourceSort = (typeof SOURCE_SORTS)[number]
/** Order of the list when no sort is given and there is no search query to rank by. */
export const DEFAULT_SORT: SourceSort = '-updated'
export type SortKey = 'name' | 'signals' | 'published' | 'updated'

/** Number of rows on one page of the Sources screen. */
export const SOURCES_PAGE_SIZE = 50

/** Build the Sources screen URL for a view, as the `GET /api/sources` query that lists the same rows. */
export function sourcesHref(view: SourceListQuery): string {
  return viewHref('/plan/sources', {
    status: view.status,
    stub: view.stub,
    q: view.q,
    sort: view.sort,
    label: view.label,
    territory: view.territory,
    limit: view.limit === SOURCES_PAGE_SIZE ? undefined : view.limit,
    offset: view.offset || undefined,
  })
}

/** Return the order a click on a column header switches to: flip the active column, or start a new one in its natural direction. */
export function nextSort(current: SourceSort | undefined, key: SortKey): SourceSort {
  if (current === key) return `-${key}`
  if (current === `-${key}`) return key
  return key === 'name' ? key : `-${key}`
}
