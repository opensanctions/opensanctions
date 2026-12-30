import EmptyState from '@/components/EmptyState'
import FilterBar from '@/components/FilterBar'
import FilterMenu from '@/components/FilterMenu'
import FilterPill from '@/components/FilterPill'
import ListSearch from '@/components/ListSearch'
import NoAccess from '@/components/NoAccess'
import Notice from '@/components/Notice'
import Pager from '@/components/Pager'
import PositionsTable from '@/components/positions/PositionsTable'
import ShortcutsHelp from '@/components/positions/ShortcutsHelp'
import TerritoryFilterMenu from '@/components/TerritoryFilterMenu'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { UnavailableError } from '@/lib/core/errors'
import { formatCount } from '@/lib/core/format'
import { parse } from '@/lib/core/schemas'
import { territoryNames } from '@/lib/core/territories'
import { viewHref } from '@/lib/core/view'
import { getZavodDb } from '@/lib/core/zavod'
import { pepWord, territoryText } from '@/lib/positions/display'
import { topicLabels, topicWord } from '@/lib/positions/labels'
import { listPositions, getPositionFacets } from '@/lib/positions/read'
import { PositionListQuery } from '@/lib/positions/schemas'
import styles from '@/styles/positions/Positions.module.scss'

export const dynamic = 'force-dynamic'

const DECISIONS = [
  { value: 'true', is: true },
  { value: 'false', is: false },
  { value: 'null', is: null },
] as const

export default async function PositionsPage({ searchParams }: PageProps<'/positions'>) {
  const access = await pageAccess('position')
  if (!access) return <NoAccess resource="position" />
  const zavod = await getZavodDb('position').catch((error: unknown) => {
    if (error instanceof UnavailableError) return error
    throw error
  })
  if (zavod instanceof UnavailableError) {
    return (
      <>
        <Toolbar title="Positions" />
        <Notice>Positions cannot be shown: {zavod.message}.</Notice>
      </>
    )
  }

  const view = parse(PositionListQuery, await searchParams)
  const [facets, names] = await Promise.all([getPositionFacets(zavod), territoryNames()])
  const list = await listPositions(zavod, view, facets)
  const params = { dataset: view.dataset, country: view.country, is_pep: view.is_pep, topic: view.topic }
  const go = (next: Partial<PositionListQuery>) =>
    viewHref('/positions', { q: view.q, ...params, ...next })
  const territories = Object.fromEntries(
    list.positions.map((position) => [
      position.entity_id,
      territoryText(position.countries, position.subnational_areas, names),
    ]),
  )

  return (
    <div className={styles.view}>
      <Toolbar title="Positions" meta={formatCount(list.total)}>
        <ShortcutsHelp topicLabels={topicLabels()} />
      </Toolbar>
      <FilterBar>
        <ListSearch
          label="Search positions"
          placeholder="Search name or exact ID"
          path="/positions"
          q={view.q}
          params={params}
        />
        {view.country ? (
          <FilterPill name="Territory" removeHref={go({ country: undefined })}>
            {names.get(view.country) ?? view.country}
          </FilterPill>
        ) : (
          <TerritoryFilterMenu
            options={facets.countries.map((country) => ({
              code: country.value,
              name: names.get(country.value) ?? country.value,
              count: country.count,
              href: go({ country: country.value }),
            }))}
          />
        )}
        {view.dataset ? (
          <FilterPill name="Dataset" removeHref={go({ dataset: undefined })}>
            {view.dataset}
          </FilterPill>
        ) : (
          <FilterMenu
            label="Dataset"
            options={facets.datasets.map((dataset) => ({
              label: dataset.value,
              count: dataset.count,
              href: go({ dataset: dataset.value }),
            }))}
          />
        )}
        {view.is_pep ? (
          <FilterPill name="PEP status" removeHref={go({ is_pep: undefined })}>
            {pepWord(DECISIONS.find((decision) => decision.value === view.is_pep)!.is)}
          </FilterPill>
        ) : (
          <FilterMenu
            label="PEP status"
            options={DECISIONS.map((decision) => ({
              label: pepWord(decision.is),
              count: facets.is_pep[decision.value],
              href: go({ is_pep: decision.value }),
            }))}
          />
        )}
        {view.topic ? (
          <FilterPill name="Topic" removeHref={go({ topic: undefined })}>
            {topicWord(view.topic)}
          </FilterPill>
        ) : (
          <FilterMenu
            label="Topic"
            options={[...facets.topics]
              .sort((a, b) => b.count - a.count)
              .map((topic) => ({
                label: topicWord(topic.value),
                count: topic.count,
                href: go({ topic: topic.value }),
              }))}
          />
        )}
      </FilterBar>
      <div className={styles.body}>
        <div className={styles.frame}>
          <PositionsTable
            key={go({ offset: view.offset })}
            positions={list.positions}
            topicLabels={topicLabels()}
            territories={territories}
            locked={access.locked}
          >
            {list.positions.length === 0 && (
              <EmptyState title="No positions match.">
                Search covers part of a name or one exact entity ID.
              </EmptyState>
            )}
          </PositionsTable>
          <Pager
            offset={view.offset}
            limit={view.limit}
            total={list.total}
            hrefFor={(offset) => go({ limit: view.limit === 50 ? undefined : view.limit, offset: offset || undefined })}
          />
        </div>
      </div>
    </div>
  )
}
