import Link from 'next/link'

import Hint from '@/components/Hint'
import type { Judgement } from '@/lib/core/nomenklatura'
import { fullTime, shortTime } from '@/lib/resolver/display'
import styles from '@/styles/resolver/Resolver.module.scss'

/** Where an ID's entity is shown; an ID that is not canonical is sent on to the entity it belongs to. */
export function entityHref(id: string): string {
  return `/resolver/${encodeURIComponent(id)}`
}

/** Where a member's line is in its entity's cluster. */
export function lineHref(canonicalId: string, member: string): string {
  return `${entityHref(canonicalId)}#${encodeURIComponent(member)}`
}

/** Link an ID to the entity it belongs to. */
export function IdLink({ id }: { id: string }) {
  return (
    <Link href={entityHref(id)} className="font-monospace" prefetch={false}>
      {id}
    </Link>
  )
}

const COLOURS: Record<Judgement, string> = {
  positive: 'text-success',
  negative: 'text-danger',
  unsure: 'text-warning',
  no_judgement: 'text-body-secondary',
}

/** Name a judgement in its colour. */
export function JudgementWord({ judgement }: { judgement: Judgement }) {
  return <span className={`fw-semibold ${COLOURS[judgement]}`}>{judgement}</span>
}

/** Show when a decision was made or deleted: to the minute, in full on hover. */
export function DecisionTime({ at }: { at: string }) {
  return (
    <Hint text={fullTime(at)}>
      <time className="font-monospace text-body-secondary" dateTime={`${at}Z`}>
        {shortTime(at)}
      </time>
    </Hint>
  )
}

/** Name who decided, cut to its column, in full on hover. */
export function DecisionUser({ user }: { user: string }) {
  return (
    <Hint text={user}>
      <span className={`d-block text-body-secondary ${styles.clip}`}>{user}</span>
    </Hint>
  )
}
