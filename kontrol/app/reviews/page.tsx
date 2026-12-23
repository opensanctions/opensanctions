import NoAccess from '@/components/NoAccess'
import Notice from '@/components/Notice'
import DatasetsTable from '@/components/reviews/DatasetsTable'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { UnavailableError } from '@/lib/core/errors'
import { formatCount } from '@/lib/core/format'
import { zavodForPage } from '@/lib/core/zavod'
import { reviewDatasets } from '@/lib/reviews/read'

export const dynamic = 'force-dynamic'

export default async function ReviewsPage() {
  const access = await pageAccess('review')
  if (!access) return <NoAccess resource="review" />
  const zavod = await zavodForPage()
  if (zavod instanceof UnavailableError) {
    return (
      <>
        <Toolbar title="Reviews" />
        <Notice>Reviews cannot be shown: {zavod.message}.</Notice>
      </>
    )
  }

  const datasets = await reviewDatasets(zavod)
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
      <DatasetsTable datasets={datasets} />
    </>
  )
}
