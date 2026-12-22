import Link from 'next/link'

import type { SourceEvent } from '@/lib/plan/schemas'
import { formatTime } from '@/lib/core/format'
import { ListGroup, ListGroupItem } from 'react-bootstrap'

const CHANGED_FIELDS: Record<string, string> = { note: 'note', url: 'link', requested_on: 'date', company: 'customer' }

type Ref = { id: number; name: string } | null | undefined
type Company = { id: string; name: string | null }

function SourceLink({ source }: { source: Ref }) {
  if (!source) return null
  return <Link href={`/plan/sources/${source.id}`}>“{source.name}”</Link>
}

function describe(event: SourceEvent): React.ReactNode {
  const d = event.detail as Record<string, never>
  const company = (c: Company) => c.name ?? c.id
  switch (event.kind) {
    case 'created':
      return d.stub ? 'created stub' : 'created source'
    case 'renamed':
      return `renamed from “${d.from}”`
    case 'confirmed':
      return 'confirmed as its own source'
    case 'merged_in':
      return <>merged “{(d.source as Ref)?.name}” into this</>
    case 'merged_away':
      return <>merged into <SourceLink source={d.into} /></>
    case 'dataset_linked':
      return <>linked dataset <code>{d.dataset}</code>{d.from && <> from <SourceLink source={d.from} /></>}</>
    case 'dataset_unlinked':
      return <>moved dataset <code>{d.dataset}</code> to <SourceLink source={d.to} /></>
    case 'issue_linked':
      return <>linked issue #{d.number}{d.from && <> from <SourceLink source={d.from} /></>}</>
    case 'issue_unlinked':
      return <>moved issue #{d.number} to <SourceLink source={d.to} /></>
    case 'signal_added':
      return `added signal from ${company(d.company)}`
    case 'signal_moved_in':
      return <>moved signal from {company(d.company)} here from <SourceLink source={d.from} /></>
    case 'signal_moved_out':
      return <>moved signal from {company(d.company)} to <SourceLink source={d.to} /></>
    case 'signal_removed':
      return `removed signal from ${company(d.company)}`
    case 'signal_changed':
      return `edited signal from ${company(d.company)}: ${Object.keys(d.changes)
        .map((field) => CHANGED_FIELDS[field] ?? field)
        .join(', ')}`
    case 'alias_added':
      return `added alias “${d.alias}”`
    case 'alias_removed':
      return `removed alias “${d.alias}”`
    case 'territory_added':
      return <>added territory <code>{d.code}</code></>
    case 'territory_removed':
      return <>removed territory <code>{d.code}</code></>
    case 'status_changed':
      return `status ${d.from} → ${d.to}`
  }
}

function actor(name: string | null): string {
  return name ? name.split('@')[0] : 'sync'
}

/**
 * Show a source's history, newest first.
 *
 * Pass the names of sources merged into it so their entries can be marked as coming from them.
 */
export default function SourceHistory({ events, merged }: { events: SourceEvent[]; merged: Map<number, string> }) {
  if (events.length === 0) return <div className="card-body text-body-secondary">No changes recorded yet.</div>
  return (
    <ListGroup variant="flush">
      {events.map((event) => (
        <ListGroupItem key={event.id} className="d-flex gap-3">
          <time className="font-monospace text-body-tertiary text-nowrap">{formatTime(event.at)}</time>
          <span>
            <span className="fw-semibold">{actor(event.actor)}</span> {describe(event)}
            {merged.has(event.source_id) && (
              <span className="text-body-secondary"> · via “{merged.get(event.source_id)}”</span>
            )}
          </span>
        </ListGroupItem>
      ))}
    </ListGroup>
  )
}
