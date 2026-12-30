'use client'

import { useState } from 'react'
import { Card } from 'react-bootstrap'
import { BoxArrowUpRight } from 'react-bootstrap-icons'
import TurndownService from 'turndown'

import EmptyState from '@/components/EmptyState'
import CodeView from '@/components/reviews/CodeView'
import PanelTabs from '@/components/reviews/PanelTabs'
import { hostname } from '@/lib/core/format'
import { toYaml } from '@/lib/reviews/draft'
import type { Review } from '@/lib/reviews/schemas'
import styles from '@/styles/reviews/Entry.module.scss'

type View = 'web' | 'markdown' | 'json' | 'text' | 'image'

/** The ways a source document can be shown, by what it is; the first is what opens. */
function viewsOf(mimeType: string | null): { key: View; label: string }[] {
  if (mimeType === 'text/html') {
    return [
      { key: 'web', label: 'Web page' },
      { key: 'markdown', label: 'Markdown' },
      { key: 'text', label: 'HTML' },
    ]
  }
  if (mimeType === 'application/json') return [{ key: 'json', label: 'JSON as YAML' }]
  if (mimeType === 'text/plain') return [{ key: 'text', label: 'Plain text' }]
  if (mimeType === 'image/png') return [{ key: 'image', label: 'Image' }]
  return [{ key: 'text', label: mimeType ?? 'Source' }]
}

const FIND = 'review-find'

/** Mark every place a text appears in a rendered page, and bring the first into view. */
function mark(page: HTMLElement, find: string | undefined): void {
  if (typeof Highlight === 'undefined') return
  CSS.highlights.delete(FIND)
  if (!find) return
  const ranges: Range[] = []
  const walker = document.createTreeWalker(page, NodeFilter.SHOW_TEXT)
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    const text = (node.textContent ?? '').toLowerCase()
    for (let at = text.indexOf(find.toLowerCase()); at >= 0; at = text.indexOf(find.toLowerCase(), at + find.length)) {
      const range = new Range()
      range.setStart(node, at)
      range.setEnd(node, at + find.length)
      ranges.push(range)
    }
  }
  if (ranges.length === 0) return
  CSS.highlights.set(FIND, new Highlight(...ranges))
  ranges[0].startContainer.parentElement?.scrollIntoView({ block: 'nearest' })
}

/** Render a scraped web page as itself, through the browser's sanitizer, so nothing in it can run. */
function WebPage({ html, find, onSelect }: { html: string; find?: string; onSelect: (text: string) => void }) {
  const show = (page: HTMLDivElement | null) => {
    if (!page) return
    if (!('setHTML' in page)) {
      page.textContent = 'This browser cannot show a web page safely. Use the Markdown or HTML tab.'
      return
    }
    ;(page as HTMLDivElement & { setHTML: (html: string) => void }).setHTML(html)
    mark(page, find)
  }
  const select = () => {
    const text = window.getSelection()?.toString().trim()
    if (text) onSelect(text)
  }
  return <div ref={show} className={styles.web} onMouseUp={select} />
}

function asYaml(text: string): string {
  try {
    return toYaml(JSON.parse(text))
  } catch {
    return text
  }
}

/**
 * Show a review's source document in the ways its kind allows, with where it comes from.
 *
 * `find` is marked wherever it appears; `onSelect` hears text selected in the document.
 */
export default function SourcePanel({
  review,
  find,
  onSelect,
}: {
  review: Pick<Review, 'source_value' | 'source_mime_type' | 'source_label' | 'source_url'>
  find?: string
  onSelect: (text: string) => void
}) {
  const views = viewsOf(review.source_mime_type)
  const [view, setView] = useState<View>(views[0].key)
  const source = review.source_value
  return (
    <Card className={styles.panel} as="section" aria-label="Source document">
      <PanelTabs label="Source document" tabs={views} selected={view} onSelect={setView}>
        <span className={styles.label}>{review.source_label}</span>
        {review.source_url && (
          <a
            className="btn btn-outline-secondary btn-sm text-nowrap"
            href={review.source_url}
            target="_blank"
            rel="noopener noreferrer"
          >
            Open on {hostname(review.source_url)} <BoxArrowUpRight aria-hidden="true" />
          </a>
        )}
      </PanelTabs>
      <div className={styles.body}>
        {source === null || source === '' ? (
          <EmptyState title="No source document." />
        ) : view === 'web' ? (
          <WebPage html={source} find={find} onSelect={onSelect} />
        ) : view === 'image' ? (
          <img className={styles.image} src={source} alt={review.source_label ?? 'Source document'} />
        ) : view === 'markdown' ? (
          <CodeView
            label="Source document as Markdown"
            language="markdown"
            value={new TurndownService().turndown(source)}
            find={find}
            onSelect={onSelect}
          />
        ) : view === 'json' ? (
          <CodeView label="Source document as YAML" language="yaml" value={asYaml(source)} find={find} onSelect={onSelect} />
        ) : (
          <CodeView label="Source document" value={source} find={find} onSelect={onSelect} />
        )}
      </div>
    </Card>
  )
}
