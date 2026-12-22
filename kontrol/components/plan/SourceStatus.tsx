import { Badge } from 'react-bootstrap'

import type { SourceStatus as Status } from '@/lib/plan/schemas'

// A live source is the healthy state. The rest say what stands between a source
// and being live, or that it no longer is.
const PILLS: Partial<Record<Status, { bg: string; text?: string }>> = {
  pending: { bg: 'warning-subtle', text: 'warning' },
  untracked: { bg: 'info-subtle', text: 'info' },
  deprecated: { bg: 'danger-subtle', text: 'danger' },
  closed: { bg: 'light' },
}

/** Show a source's status as a word, muted when live, so only the exception stands out. */
export default function SourceStatus({ status }: { status: Status }) {
  const pill = PILLS[status]
  if (!pill) return <span className="text-body-secondary">{status}</span>
  return (
    <Badge bg={pill.bg} text={pill.text}>
      {status}
    </Badge>
  )
}
