import FilterBar from '@/components/FilterBar'
import ListSearch from '@/components/ListSearch'
import NoAccess from '@/components/NoAccess'
import Notice from '@/components/Notice'
import DatasetsTable from '@/components/reviews/DatasetsTable'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { UnavailableError } from '@/lib/core/errors'
import { formatCount } from '@/lib/core/format'
import { parse } from '@/lib/core/schemas'
import { zavodForPage } from '@/lib/core/zavod'
import { matchDatasets } from '@/lib/reviews/display'
import { listReviewDatasets } from '@/lib/reviews/read'
import { ReviewDatasetsView } from '@/lib/reviews/schemas'

export const dynamic = 'force-dynamic'

export default async function ReviewsPage({ searchParams }: PageProps<'/reviews'>) {
  const access = await pageAccess('review')
  if (!access) return <NoAccess resource="review" />
  const zavod = await zavodForPage('review', 'review_entity')
  if (zavod instanceof UnavailableError) {
    return (
      <>
        <Toolbar title="Reviews" />
        <Notice>Reviews cannot be shown: {zavod.message}.</Notice>
      </>
    )
  }

  const { q } = parse(ReviewDatasetsView, await searchParams)
  const datasets = await listReviewDatasets(zavod)
  const open = datasets.filter((dataset) => dataset.todo > 0)
  const todo = open.reduce((sum, dataset) => sum + dataset.todo, 0)

  return (
    <>
      <Toolbar title="Reviews" meta={formatCount(todo)}>
        <span className="text-body-secondary">
          to review in {formatCount(open.length)} of {formatCount(datasets.length)} datasets · latest run of each
          dataset only
        </span>
      </Toolbar>
      <FilterBar>
        <ListSearch label="Filter datasets" placeholder="Filter datasets" path="/reviews" q={q} params={{}} />
      </FilterBar>
      <DatasetsTable datasets={matchDatasets(datasets, q)} canStart={!access.locked} />
    </>
  )
}
