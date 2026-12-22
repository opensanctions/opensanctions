'use client'

import Link from 'next/link'
import { useId, useRef, useState, useTransition } from 'react'
import Card from 'react-bootstrap/Card'
import { BoxArrowUpRight } from 'react-bootstrap-icons'

import { addSignalAction, findCompaniesAction, findSourcesAction, lastRequestedAction } from '@/app/plan/actions'
import { NEW_ISSUE_HINT, NEW_ISSUE_URL } from '@/lib/plan/constants'
import type { Company, SourceSummary } from '@/lib/plan/schemas'
import SourceStatus from '@/components/plan/SourceStatus'
import styles from '@/styles/plan/AddSignalForm.module.scss'

const HUBSPOT_DELAY_MS = 300

type ComboboxProps<T> = {
  label: string
  placeholder: string
  search: (q: string) => Promise<{ items: T[]; warning?: string }>
  itemKey: (item: T) => string | number
  itemText: (item: T) => string
  renderItem: (item: T) => React.ReactNode
  onPick: (item: T | null) => void
  hint: React.ReactNode
  empty?: React.ReactNode
  delay?: number
}

/** Search as the user types and let them pick one result with the mouse or the arrow keys. */
function Combobox<T>({ label, placeholder, search, itemKey, itemText, renderItem, onPick, hint, empty, delay }: ComboboxProps<T>) {
  const id = useId()
  const [text, setText] = useState('')
  const [results, setResults] = useState<{ q: string; items: T[]; warning?: string } | null>(null)
  const [open, setOpen] = useState(false)
  const [active, setActive] = useState(0)
  const latest = useRef('')
  const timer = useRef<ReturnType<typeof setTimeout>>(undefined)

  const lookup = async (q: string) => {
    const found = await search(q)
    if (latest.current === q) {
      setResults({ q, ...found })
      setActive(0)
    }
  }

  const pick = (item: T) => {
    setText(itemText(item))
    setOpen(false)
    onPick(item)
  }
  const items = results && results.q === text.trim() ? results.items : []
  const showMenu = open && results !== null && results.q === text.trim() && (items.length > 0 || empty !== undefined)

  return (
    <div>
      <label className="form-label" htmlFor={id}>
        {label}
      </label>
      <div className={styles.combo}>
        <input
          id={id}
          className="form-control"
          value={text}
          placeholder={placeholder}
          autoComplete="off"
          role="combobox"
          aria-expanded={showMenu}
          aria-controls={`${id}-list`}
          onChange={(event) => {
            setText(event.target.value)
            setOpen(true)
            onPick(null)
            const q = event.target.value.trim()
            latest.current = q
            clearTimeout(timer.current)
            if (!q) return
            if (delay) timer.current = setTimeout(() => lookup(q), delay)
            else lookup(q)
          }}
          onBlur={() => setOpen(false)}
          onKeyDown={(event) => {
            if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
              event.preventDefault()
              setOpen(true)
              const step = event.key === 'ArrowDown' ? 1 : -1
              setActive((a) => (items.length ? (a + step + items.length) % items.length : 0))
            } else if (event.key === 'Enter' && showMenu && items[active]) {
              event.preventDefault()
              pick(items[active])
            } else if (event.key === 'Escape') {
              setOpen(false)
            }
          }}
        />
        {showMenu && (
          <div id={`${id}-list`} role="listbox" className={`dropdown-menu show ${styles.menu}`}>
            {items.map((item, i) => (
              <div
                key={itemKey(item)}
                role="option"
                aria-selected={i === active}
                className={`dropdown-item ${styles.option} ${i === active ? 'active' : ''}`}
                onMouseDown={(event) => event.preventDefault()}
                onMouseEnter={() => setActive(i)}
                onClick={() => pick(item)}
              >
                {renderItem(item)}
              </div>
            ))}
            {items.length === 0 && <div className="px-2 py-1 small text-body-secondary" onMouseDown={(event) => event.preventDefault()}>{empty}</div>}
          </div>
        )}
      </div>
      <div className="form-text">{results?.warning ?? hint}</div>
    </div>
  )
}

/**
 * Record one customer request for a source, from the Customers list or a customer's page.
 *
 * With `company` set the customer is fixed; otherwise the form searches cached and HubSpot companies.
 */
export default function AddSignalForm({ company: fixed, locked }: { company?: Company; locked?: string }) {
  const [company, setCompany] = useState<Company | null>(fixed ?? null)
  const [source, setSource] = useState<SourceSummary | null>(null)
  const [note, setNote] = useState('')
  const [url, setUrl] = useState('')
  const [round, setRound] = useState(0)
  const [prior, setPrior] = useState<{ key: string; on: string | null } | null>(null)
  const [result, setResult] = useState<{ company?: Company; error?: string } | null>(null)
  const [pending, startTransition] = useTransition()

  const pairKey = company && source ? `${company.id}:${source.id}` : null
  const pickPair = (c: Company | null, s: SourceSummary | null) => {
    setCompany(c)
    setSource(s)
    if (c && s) lastRequestedAction(c.id, s.id).then((on) => setPrior({ key: `${c.id}:${s.id}`, on }))
  }
  const repeat = prior && prior.key === pairKey ? prior.on : null

  const submit = (event: React.FormEvent) => {
    event.preventDefault()
    if (!company || !source) return
    startTransition(async () => {
      const outcome = await addSignalAction({ company: company.id, source: source.id, note, url: url.trim() || null })
      setResult(outcome)
      if (!outcome.error) {
        setSource(null)
        setNote('')
        setUrl('')
        setRound((r) => r + 1)
      }
    })
  }

  return (
    <Card as="form" onSubmit={submit}>
      <Card.Header>Add signal</Card.Header>
      <Card.Body as="fieldset" disabled={locked !== undefined} className="d-flex flex-column gap-3">
        {locked && <div className="small text-body-secondary">{locked}.</div>}
        {!fixed && (
          <Combobox<Company>
            label="Customer"
            placeholder="HubSpot company name or ID"
            search={async (q) => {
              const found = await findCompaniesAction(q)
              return { items: found.companies, warning: found.warning }
            }}
            itemKey={(c) => c.id}
            itemText={(c) => c.name ?? c.id}
            renderItem={(c) => (
              <>
                <span className="flex-fill text-truncate">{c.name ?? c.id}</span>
                <span className="small text-body-tertiary text-nowrap">{c.domain}</span>
              </>
            )}
            onPick={(picked) => pickPair(picked, source)}
            hint={
              company ? (
                <>
                  Selected · <span className="font-monospace">hubspot {company.id}</span>
                </>
              ) : (
                'Search by name, domain or HubSpot ID.'
              )
            }
            empty="No matching company in HubSpot."
            delay={HUBSPOT_DELAY_MS}
          />
        )}
        <Combobox<SourceSummary>
          key={round}
          label="Source"
          placeholder="Search names, aliases, hostnames"
          search={async (q) => ({ items: await findSourcesAction(q) })}
          itemKey={(s) => s.id}
          itemText={(s) => s.name}
          renderItem={(s) => (
            <>
              <span className="flex-fill text-truncate">{s.name}</span>
              {s.issues.length > 0 && <span className="small text-body-tertiary">#{s.issues[0].number}</span>}
              <SourceStatus status={s.status} />
            </>
          )}
          onPick={(picked) => {
            pickPair(company, picked)
            if (picked) setResult(null)
          }}
          hint={
            repeat ? (
              <span className="text-warning">Already requested {repeat}</span>
            ) : (
              <>
                Matches as you type. Pick one with <kbd>↑</kbd> <kbd>↓</kbd> <kbd>↵</kbd>.
              </>
            )
          }
          empty={
            <>
              No matching source.{' '}
              <a href={NEW_ISSUE_URL} target="_blank" rel="noopener" title={NEW_ISSUE_HINT}>
                Open a crawler-planning issue <BoxArrowUpRight aria-hidden="true" />
              </a>
              <div>No customer names: the repo is public.</div>
            </>
          }
        />
        <div>
          <label className="form-label" htmlFor="signal-note">
            Note
          </label>
          <textarea
            id="signal-note"
            className="form-control"
            value={note}
            onChange={(event) => setNote(event.target.value)}
            placeholder="What they asked for, and where"
          />
        </div>
        <div>
          <label className="form-label" htmlFor="signal-url">
            Link <span className="ms-1 fw-normal text-body-secondary">optional</span>
          </label>
          <input
            id="signal-url"
            className="form-control"
            type="url"
            inputMode="url"
            value={url}
            onChange={(event) => setUrl(event.target.value)}
            placeholder="HubSpot ticket or conversation, Slack thread"
          />
        </div>
        <div className="d-flex align-items-center gap-3">
          <button
            className="btn btn-primary flex-shrink-0"
            type="submit"
            disabled={!company || !source || pending}
            title={!company ? 'Pick a customer from the list' : !source ? 'Pick a source from the list' : undefined}
          >
            Add signal
          </button>
          {result?.error && <span className="text-danger">{result.error}</span>}
          {result?.company &&
            (fixed ? (
              <span className="text-success">Signal added.</span>
            ) : (
              <Link href={`/plan/customers/${result.company.id}`}>Added for {result.company.name ?? result.company.id} →</Link>
            ))}
        </div>
      </Card.Body>
    </Card>
  )
}
