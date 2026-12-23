import Link from 'next/link'
import { Fragment } from 'react'
import { Table } from 'react-bootstrap'

import EmptyState from '@/components/EmptyState'
import Frame from '@/components/Frame'
import Hint from '@/components/Hint'
import { DecisionTime, DecisionUser, IdLink, JudgementWord, lineHref } from '@/components/resolver/parts'
import { fullTime } from '@/lib/resolver/display'
import type { HistoryRow } from '@/lib/resolver/display'
import styles from '@/styles/resolver/Resolver.module.scss'

/** Tell how an entity's decisions came about: each change with the judgements its pair had before. */
export default function HistoryTable({ canonicalId, rows }: { canonicalId: string; rows: HistoryRow[] }) {
  return (
    <div className="p-4">
      <Frame>
        <Table hover className={styles.table}>
          <thead>
            <tr>
              <th className={styles.time}>Time</th>
              <th className={styles.note}>User</th>
              <th className={styles.word}>Judgement</th>
              <th>Record in this entity</th>
              <th>Other ID</th>
              <th className={styles.count}>State</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr key={row.decision.id}>
                <td>
                  <DecisionTime at={row.decision.created_at} />
                </td>
                <td>
                  <DecisionUser user={row.decision.user} />
                </td>
                <td>
                  {[...row.earlier, row.decision].map((decision, i) => (
                    <Fragment key={decision.id}>
                      {i > 0 && <span className="text-body-tertiary"> → </span>}
                      <JudgementWord judgement={decision.judgement} />
                    </Fragment>
                  ))}
                </td>
                <td>
                  <Link href={lineHref(canonicalId, row.member)} className="font-monospace">
                    {row.member}
                  </Link>
                </td>
                <td>
                  {row.away ? (
                    <>
                      <IdLink id={row.other} /> <span className="text-body-tertiary">not in this entity</span>
                    </>
                  ) : (
                    <Link href={lineHref(canonicalId, row.other)} className="font-monospace">
                      {row.other}
                    </Link>
                  )}
                </td>
                <td className={styles.count}>
                  {row.decision.deleted_at === null ? (
                    'live'
                  ) : (
                    <Hint text={fullTime(row.decision.deleted_at)}>
                      <span className="text-body-secondary">removed</span>
                    </Hint>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </Table>
        {rows.length === 0 && <EmptyState title="No decision matches these filters." />}
        <div className={styles.foot}>Live and deleted decisions that touch a current member, newest first.</div>
      </Frame>
    </div>
  )
}
