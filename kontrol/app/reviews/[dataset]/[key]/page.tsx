import NoAccess from '@/components/NoAccess'
import Notice from '@/components/Notice'
import ReviewEntry from '@/components/reviews/ReviewEntry'
import Stamp from '@/components/Stamp'
import Toolbar from '@/components/Toolbar'
import { found } from '@/lib/core/api'
import { pageAccess } from '@/lib/core/auth'
import { UnavailableError } from '@/lib/core/errors'
import { formatCount } from '@/lib/core/format'
import { zavodForPage } from '@/lib/core/zavod'
import { shortKey } from '@/lib/reviews/display'
import { getReview, getNextReview, listReviewDatasets } from '@/lib/reviews/read'
import styles from '@/styles/reviews/Entry.module.scss'

export const dynamic = 'force-dynamic'

export default async function ReviewPage({ params }: PageProps<'/reviews/[dataset]/[key]'>) {
  const access = await pageAccess('review')
  if (!access) return <NoAccess resource="review" />
  const dataset = decodeURIComponent((await params).dataset)
  const key = decodeURIComponent((await params).key)
  const path = `/reviews/${encodeURIComponent(dataset)}`
  const parents = [
    { href: '/reviews', label: 'Reviews' },
    { href: path, label: dataset },
  ]
  const zavod = await zavodForPage('review', 'review_entity')
  if (zavod instanceof UnavailableError) {
    return (
      <>
        <Toolbar title={shortKey(key)} parents={parents} />
        <Notice>Reviews cannot be shown: {zavod.message}.</Notice>
      </>
    )
  }

  const [review, datasets, next] = await Promise.all([
    found(() => getReview(zavod, dataset, key)),
    listReviewDatasets(zavod),
    getNextReview(zavod, dataset, key, access.account),
  ])
  const left = datasets.find((row) => row.dataset === dataset)?.todo ?? 0

  return (
    <div className={styles.view}>
      <Toolbar title={shortKey(key)} parents={parents}>
        <span className="text-body-secondary">
          {review.accepted ? 'Accepted' : 'Not accepted, last changed'} <Stamp at={review.modified_at} /> by{' '}
          {review.modified_by}
          {!review.current && ' · no longer asked for by the latest run'}
        </span>
        <span className="font-monospace text-body-tertiary">{formatCount(left)} left to review</span>
      </Toolbar>
      <ReviewEntry
        key={review.modified_at.toISOString()}
        review={review}
        skipHref={next !== null && next !== key ? `${path}/${encodeURIComponent(next)}` : undefined}
        locked={access.locked}
      />
    </div>
  )
}
