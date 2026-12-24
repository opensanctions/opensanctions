import Link from 'next/link'

import { REVIEW_STATUSES } from '@/lib/reviews/schemas'

type Status = (typeof REVIEW_STATUSES)[number]

const LABELS: Record<Status, string> = { todo: 'To review', accepted: 'Accepted' }

/**
 * Switch a dataset's review list between all reviews, those to do and those accepted.
 *
 * `hrefFor` builds the list at a status, keeping its search; no status is the whole list.
 */
export default function StatusSwitch({
  status,
  hrefFor,
}: {
  status?: Status
  hrefFor: (status: Status | undefined) => string
}) {
  const options: { value: Status | undefined; label: string }[] = [
    { value: undefined, label: 'All' },
    ...REVIEW_STATUSES.map((value) => ({ value, label: LABELS[value] })),
  ]
  return (
    <div className="btn-group" role="group" aria-label="Status">
      {options.map((option) => (
        <Link
          key={option.label}
          href={hrefFor(option.value)}
          className={`btn btn-outline-secondary ${option.value === status ? 'active' : ''}`}
          aria-current={option.value === status ? 'page' : undefined}
        >
          {option.label}
        </Link>
      ))}
    </div>
  )
}
