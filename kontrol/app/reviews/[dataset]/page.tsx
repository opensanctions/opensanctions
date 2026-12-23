import Link from 'next/link'
import { Table } from 'react-bootstrap'
import { PlayFill } from 'react-bootstrap-icons'

import Code from '@/components/Code'
import EmptyState from '@/components/EmptyState'
import FilterBar from '@/components/FilterBar'
import Frame from '@/components/Frame'
import ListSearch from '@/components/ListSearch'
import NoAccess from '@/components/NoAccess'
import Notice from '@/components/Notice'
import Pager from '@/components/Pager'
import ExtractionBits from '@/components/reviews/ExtractionBits'
import StatusSwitch from '@/components/reviews/StatusSwitch'
import SortHeader from '@/components/SortHeader'
import Stamp from '@/components/Stamp'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { UnavailableError } from '@/lib/core/errors'
import { formatCount, hostname } from '@/lib/core/format'
import { parse } from '@/lib/core/schemas'
import { viewHref } from '@/lib/core/view'
import { zavodForPage } from '@/lib/core/zavod'
import { shortKey, startHref } from '@/lib/reviews/display'
import { listReviews, listReviewDatasets } from '@/lib/reviews/read'
import { ReviewListQuery } from '@/lib/reviews/schemas'
import styles from '@/styles/reviews/Reviews.module.scss'

export const dynamic = 'force-dynamic'

const REVIEWS_CRUMB = { href: '/reviews', label: 'Reviews' }
// The page size the bare URL shows, which is the default of `ReviewListQuery`.
const DEFAULT_LIMIT = 50

export default async function ReviewDatasetPage({ params, searchParams }: PageProps<'/reviews/[dataset]'>) {
  const access = await pageAccess('review')
  if (!access) return <NoAccess resource="review" />
  const dataset = decodeURIComponent((await params).dataset)
  const zavod = await zavodForPage('review', 'review_entity')
  if (zavod instanceof UnavailableError) {
    return (
      <>
        <Toolbar title={dataset} parents={[REVIEWS_CRUMB]} />
        <Notice>Reviews cannot be shown: {zavod.message}.</Notice>
      </>
    )
  }

  const view = parse(ReviewListQuery, await searchParams)
  const [list, datasets] = await Promise.all([listReviews(zavod, dataset, view), listReviewDatasets(zavod)])
  const stats = datasets.find((row) => row.dataset === dataset)
  const path = `/reviews/${encodeURIComponent(dataset)}`
  const params_ = { status: view.status, sort: view.sort }
  const go = (next: Partial<ReviewListQuery>) => viewHref(path, { q: view.q, ...params_, ...next })
  // The Modified header steps through the orders: the default, oldest change first, newest first.
  const nextSort = view.sort === undefined ? 'modified' : view.sort === 'modified' ? '-modified' : undefined

  return (
    <>
      <Toolbar
        title={dataset}
        parents={[REVIEWS_CRUMB]}
        meta={stats && `${formatCount(stats.todo)} to review of ${formatCount(stats.total)}`}
      >
        {stats && stats.todo > 0 && !access.locked && (
          <Link href={startHref(dataset)} className="btn btn-primary" prefetch={false}>
            <PlayFill aria-hidden="true" /> Start reviews
          </Link>
        )}
      </Toolbar>
      <FilterBar>
        <ListSearch
          label="Search reviews"
          placeholder="Search source, extraction, URL or reviewer"
          path={path}
          q={view.q}
          params={params_}
        />
        <StatusSwitch status={view.status} hrefFor={(status) => go({ status })} />
      </FilterBar>
      <div className="p-4">
        <Frame>
          <Table hover className={styles.table}>
            <thead>
              <tr>
                <th className={styles.key}>Key</th>
                <th>Extraction</th>
                <th className={styles.status}>Status</th>
                <SortHeader
                  href={go({ sort: nextSort })}
                  direction={view.sort === 'modified' ? 'asc' : view.sort === '-modified' ? 'desc' : undefined}
                  className={styles.modified}
                >
                  Modified
                </SortHeader>
                <th className={styles.by}>By</th>
                <th className={styles.source}>Source</th>
              </tr>
            </thead>
            <tbody>
              {list.reviews.map((review) => (
                <tr key={review.key}>
                  <td>
                    <Link href={`${path}/${encodeURIComponent(review.key)}`}>
                      <Code title={review.key}>{shortKey(review.key)}</Code>
                    </Link>
                  </td>
                  <td>
                    <ExtractionBits data={review.extracted_data} />
                  </td>
                  <td className={`fw-semibold ${review.accepted ? 'text-success' : 'text-warning'}`}>
                    {review.accepted ? 'Accepted' : 'To review'}
                  </td>
                  <td>
                    <Stamp at={review.modified_at} />
                  </td>
                  <td className={`text-body-secondary ${styles.clip}`}>{review.modified_by}</td>
                  <td className={styles.clip}>
                    {review.source_url && (
                      <a href={review.source_url} target="_blank" rel="noopener noreferrer">
                        {hostname(review.source_url)}
                      </a>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </Table>
          {list.reviews.length === 0 && (
            <EmptyState title="No reviews match.">
              Every word must appear in the source, the extraction, the URL or the reviewer.
            </EmptyState>
          )}
          <Pager
            offset={view.offset}
            limit={view.limit}
            total={list.total}
            hrefFor={(offset) => go({ limit: view.limit === DEFAULT_LIMIT ? undefined : view.limit, offset: offset || undefined })}
          />
        </Frame>
      </div>
    </>
  )
}
