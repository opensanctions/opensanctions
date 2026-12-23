import { redirect } from 'next/navigation'

import NoAccess from '@/components/NoAccess'
import Notice from '@/components/Notice'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { UnavailableError } from '@/lib/core/errors'
import { zavodForPage } from '@/lib/core/zavod'
import { getNextReview } from '@/lib/reviews/read'

export const dynamic = 'force-dynamic'

/** Open the account's first review to do in a dataset, or the index of datasets when none is left. */
export default async function StartReviewsPage({ params }: PageProps<'/reviews/[dataset]/start'>) {
  const access = await pageAccess('review')
  if (!access) return <NoAccess resource="review" />
  const dataset = decodeURIComponent((await params).dataset)
  const zavod = await zavodForPage('review', 'review_entity')
  if (zavod instanceof UnavailableError) {
    return (
      <>
        <Toolbar title={dataset} parents={[{ href: '/reviews', label: 'Reviews' }]} />
        <Notice>Reviews cannot be shown: {zavod.message}.</Notice>
      </>
    )
  }
  const first = await getNextReview(zavod, dataset, undefined, access.account)
  redirect(first === null ? '/reviews' : `/reviews/${encodeURIComponent(dataset)}/${encodeURIComponent(first)}`)
}
