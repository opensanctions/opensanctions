import { redirect } from 'next/navigation'
import { Table } from 'react-bootstrap'

import EmptyState from '@/components/EmptyState'
import FilterBar from '@/components/FilterBar'
import Frame from '@/components/Frame'
import NoAccess from '@/components/NoAccess'
import Notice from '@/components/Notice'
import OpenIdForm from '@/components/resolver/OpenIdForm'
import { DecisionTime, DecisionUser, entityHref, IdLink, JudgementWord } from '@/components/resolver/parts'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { NotFoundError, UnavailableError } from '@/lib/core/errors'
import { parse } from '@/lib/core/schemas'
import { viewHref } from '@/lib/core/view'
import { zavodForPage } from '@/lib/core/zavod'
import { getEntity, listDecisions } from '@/lib/resolver/read'
import { DecisionListQuery, EntryView } from '@/lib/resolver/schemas'
import styles from '@/styles/resolver/Resolver.module.scss'

export const dynamic = 'force-dynamic'

export default async function ResolverPage({ searchParams }: PageProps<'/resolver'>) {
  const access = await pageAccess('resolver')
  if (!access) return <NoAccess resource="resolver" />
  const zavod = await zavodForPage('resolver', 'statement')
  if (zavod instanceof UnavailableError) {
    return (
      <>
        <Toolbar title="Resolver" />
        <Notice>The resolver cannot be shown: {zavod.message}.</Notice>
      </>
    )
  }

  const { id } = parse(EntryView, await searchParams)
  if (id) {
    const entity = await getEntity(zavod, id).catch((error: unknown) => {
      if (error instanceof NotFoundError) return null
      throw error
    })
    if (entity) {
      const canonical = entity.canonical_id
      redirect(canonical === id ? entityHref(id) : `${viewHref(entityHref(canonical), { from: id })}#${encodeURIComponent(id)}`)
    }
  }
  const decisions = await listDecisions(zavod, parse(DecisionListQuery, {}))

  return (
    <>
      <Toolbar title="Resolver" />
      <FilterBar>
        <OpenIdForm label="Canonical or source ID" value={id} button />
      </FilterBar>
      <div className="p-4 d-flex flex-column gap-4">
        {id && (
          <Frame>
            <EmptyState title={`Nothing known about ${id}`}>
              No decision mentions this ID and no loaded dataset has statements for it. Check that the whole ID was
              copied.
            </EmptyState>
          </Frame>
        )}
        <Frame>
          <Table hover className={styles.table}>
            <thead>
              <tr>
                <th className={styles.time}>Time</th>
                <th className={styles.note}>User</th>
                <th className={styles.schema}>Judgement</th>
                <th>Pair</th>
              </tr>
            </thead>
            <tbody>
              {decisions.map((decision) => (
                <tr key={decision.id}>
                  <td>
                    <DecisionTime at={decision.created_at} />
                  </td>
                  <td>
                    <DecisionUser user={decision.user} />
                  </td>
                  <td>
                    <JudgementWord judgement={decision.judgement} />
                  </td>
                  <td>
                    <IdLink id={decision.target} /> <span className="text-body-tertiary">·</span>{' '}
                    <IdLink id={decision.source} />
                  </td>
                </tr>
              ))}
            </tbody>
          </Table>
          {decisions.length === 0 && <EmptyState title="The resolver holds no decisions." />}
          <div className={styles.foot}>The newest 50 live decisions.</div>
        </Frame>
      </div>
    </>
  )
}
