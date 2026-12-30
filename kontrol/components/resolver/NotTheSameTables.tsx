import Link from 'next/link'
import { Table } from 'react-bootstrap'

import EmptyState from '@/components/EmptyState'
import Frame from '@/components/Frame'
import { DecisionTime, DecisionUser, IdLink, JudgementWord, lineHref } from '@/components/resolver/parts'
import { formatCount } from '@/lib/core/format'
import type { notTheSame } from '@/lib/resolver/display'
import type { Entity } from '@/lib/resolver/schemas'
import styles from '@/styles/resolver/Resolver.module.scss'

/** List the decisions that keep other records out of an entity, one table per judgement. */
export default function NotTheSameTables({ entity, groups }: { entity: Entity; groups: ReturnType<typeof notTheSame> }) {
  const schemata = new Map(entity.members.map((member) => [member.id, member.schemata.join(', ')]))
  if (groups.length === 0) {
    return (
      <div className="p-4">
        <Frame>
          <EmptyState title="No negative or unsure decision touches this entity." />
        </Frame>
      </div>
    )
  }
  return (
    <div className="p-4 d-flex flex-column gap-4">
      {groups.map((group) => (
        <section key={group.judgement}>
          <h2 className={styles.heading}>
            <JudgementWord judgement={group.judgement} />{' '}
            <span className="font-monospace text-body-tertiary">{formatCount(group.rows.length)}</span>
          </h2>
          <Frame>
            <Table hover className={styles.table}>
              <thead>
                <tr>
                  <th>Other entity</th>
                  <th>Record in this entity</th>
                  <th>Other ID</th>
                  <th className={styles.schema}>Schema</th>
                  <th className={styles.note}>User</th>
                  <th className={styles.time}>Time</th>
                </tr>
              </thead>
              <tbody>
                {group.rows.map((row) => (
                  <tr key={row.decision.id}>
                    <td>{row.lead && <IdLink id={row.otherCanonical} />}</td>
                    <td>
                      <Link href={lineHref(entity.canonical_id, row.member)} className="font-monospace">
                        {row.member}
                      </Link>
                    </td>
                    <td className="font-monospace">{row.other}</td>
                    <td className="font-monospace">{schemata.get(row.member)}</td>
                    <td>
                      <DecisionUser user={row.decision.user} />
                    </td>
                    <td>
                      <DecisionTime at={row.decision.created_at} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </Table>
          </Frame>
        </section>
      ))}
    </div>
  )
}
