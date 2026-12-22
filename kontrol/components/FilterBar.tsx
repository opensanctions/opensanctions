'use client'

import Link from 'next/link'
import { useRouter } from 'next/navigation'
import { useState, useTransition } from 'react'
import Dropdown from 'react-bootstrap/Dropdown'

import Icon from './Icon'
import IssueLabel from './IssueLabel'
import type { SourceStatus } from '@/lib/core/db'
import { sourcesHref } from '@/lib/plan/sourcesHref'
import type { SourceListQuery } from '@/lib/plan/schemas'
import styles from '@/styles/Sources.module.scss'

type FilterBarProps = {
  view: SourceListQuery
  statuses: { name: SourceStatus; count: number }[]
  labels: { name: string; count: number; color?: string }[]
  territories: { code: string; name: string; count: number }[]
}

/**
 * Filter the Sources list by free text, statuses, labels and territories, keeping the address bar in step.
 *
 * Search text reaches the URL on every keystroke; statuses, labels and territories are added from menus and removed as pills.
 */
export default function FilterBar({ view, statuses, labels, territories }: FilterBarProps) {
  const router = useRouter()
  const [q, setQ] = useState(view.q ?? '')
  const [territoryQuery, setTerritoryQuery] = useState('')
  const [searching, startTransition] = useTransition()
  const go = (next: Partial<SourceListQuery>) => sourcesHref({ ...view, q: q.trim() || undefined, ...next, offset: 0 })
  const names = new Map(territories.map((t) => [t.code, t.name]))

  // Adopt the URL only when it changed from outside the box (back button, app-bar search); while our
  // own navigation is in flight, an older query can land and must not overwrite newer typing.
  const [seenQ, setSeenQ] = useState(view.q)
  if (seenQ !== view.q && !searching) {
    setSeenQ(view.q)
    if ((view.q ?? '') !== q.trim()) setQ(view.q ?? '')
  }

  const needle = territoryQuery.trim().toLowerCase()
  const territoryOptions = territories.filter(
    (t) =>
      !view.territory.includes(t.code) && (!needle || t.code.startsWith(needle) || t.name.toLowerCase().includes(needle)),
  )
  const hasFilters = view.status.length > 0 || view.label.length > 0 || view.territory.length > 0

  return (
    <div className={styles.filters}>
      <form
        role="search"
        onSubmit={(event) => event.preventDefault()}
      >
        <input
          className="form-control"
          type="search"
          value={q}
          onChange={(event) => {
            const next = event.target.value
            setQ(next)
            if (next.trim() === q.trim()) return
            startTransition(() => router.replace(go({ q: next.trim() || undefined }), { scroll: false }))
          }}
          placeholder="Search names, aliases, hostnames"
          aria-label="Search names, aliases, hostnames"
        />
      </form>
      <Dropdown>
        <Dropdown.Toggle bsPrefix={styles.chip}>
          <Icon name="plus" className={styles.chipIcon} />
          Status
        </Dropdown.Toggle>
        <Dropdown.Menu className={styles.menu}>
          {statuses
            .filter((s) => !view.status.includes(s.name))
            .map((s) => (
              <Dropdown.Item
                key={s.name}
                className={styles.menuItem}
                as={Link}
                href={go({ status: [...view.status, s.name] })}
              >
                <span className={`status-${s.name}`}>{s.name}</span>
                <span className={styles.menuCount}>{s.count.toLocaleString('en-US')}</span>
              </Dropdown.Item>
            ))}
        </Dropdown.Menu>
      </Dropdown>
      <Dropdown>
        <Dropdown.Toggle bsPrefix={styles.chip}>
          <Icon name="plus" className={styles.chipIcon} />
          Label
        </Dropdown.Toggle>
        <Dropdown.Menu className={styles.menu}>
          <div className={styles.groupLabel}>Labels by use</div>
          <div className={styles.menuList}>
            {labels
              .filter((l) => !view.label.includes(l.name))
              .map((l) => (
                <Dropdown.Item
                  key={l.name}
                  className={styles.menuItem}
                  as={Link}
                  href={go({ label: [...view.label, l.name] })}
                >
                  <IssueLabel name={l.name} color={l.color} />
                  <span className={styles.menuCount}>{l.count.toLocaleString('en-US')}</span>
                </Dropdown.Item>
              ))}
          </div>
        </Dropdown.Menu>
      </Dropdown>
      <Dropdown onToggle={(open) => open && setTerritoryQuery('')}>
        <Dropdown.Toggle bsPrefix={styles.chip}>
          <Icon name="plus" className={styles.chipIcon} />
          Territory
        </Dropdown.Toggle>
        <Dropdown.Menu className={styles.menu}>
          <input
            className="form-control form-control-sm"
            value={territoryQuery}
            onChange={(event) => setTerritoryQuery(event.target.value)}
            placeholder="Type a code or name"
            aria-label="Filter territories"
            autoFocus
          />
          <div className={styles.menuList}>
            {territoryOptions.map((t) => (
              <Dropdown.Item
                key={t.code}
                className={styles.menuItem}
                as={Link}
                href={go({ territory: [...view.territory, t.code] })}
              >
                <span className={styles.menuCode}>{t.code}</span>
                <span>{t.name}</span>
                <span className={styles.menuCount}>{t.count.toLocaleString('en-US')}</span>
              </Dropdown.Item>
            ))}
          </div>
        </Dropdown.Menu>
      </Dropdown>
      {view.status.map((s) => (
        <span key={`status:${s}`} className={styles.pill}>
          Status: <strong>{s}</strong>
          <Link href={go({ status: view.status.filter((x) => x !== s) })} aria-label={`Remove filter ${s}`} title="Remove filter">
            <Icon name="x" className={styles.pillIcon} />
          </Link>
        </span>
      ))}
      {view.label.map((l) => (
        <span key={`label:${l}`} className={styles.pill}>
          Label: <strong>{l}</strong>
          <Link href={go({ label: view.label.filter((x) => x !== l) })} aria-label={`Remove filter ${l}`} title="Remove filter">
            <Icon name="x" className={styles.pillIcon} />
          </Link>
        </span>
      ))}
      {view.territory.map((code) => (
        <span key={`territory:${code}`} className={styles.pill}>
          Territory: <strong>{code} {names.get(code)}</strong>
          <Link
            href={go({ territory: view.territory.filter((x) => x !== code) })}
            aria-label={`Remove filter ${code}`}
            title="Remove filter"
          >
            <Icon name="x" className={styles.pillIcon} />
          </Link>
        </span>
      ))}
      {hasFilters && (
        <Link className="btn btn-link btn-sm" href={go({ status: [], label: [], territory: [] })}>
          Clear filters
        </Link>
      )}
    </div>
  )
}
