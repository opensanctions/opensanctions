'use client'

import { useState } from 'react'
import { Card } from 'react-bootstrap'

import CodeView from '@/components/reviews/CodeView'
import PanelTabs from '@/components/reviews/PanelTabs'
import { changedLines } from '@/lib/reviews/draft'
import styles from '@/styles/reviews/Entry.module.scss'

const VIEWS = [
  { key: 'edit', label: 'Edit extraction' },
  { key: 'original', label: 'Original' },
  { key: 'schema', label: 'Schema' },
] as const

/**
 * Edit a review's extraction as YAML, beside the crawler's original and the schema both must match.
 *
 * `find` is marked wherever it appears; `onPick` hears a value that was clicked on, to find it in the source.
 */
export default function ExtractionPanel({
  draft,
  original,
  schema,
  find,
  onChange,
  onPick,
}: {
  draft: string
  /** The crawler's own extraction, as YAML. */
  original: string
  schema: object
  find?: string
  /** Absent when the account may not change the review. */
  onChange?: (draft: string) => void
  onPick: (value: string) => void
}) {
  const [view, setView] = useState<(typeof VIEWS)[number]['key']>('edit')
  const changed = changedLines(draft, original)
  return (
    <Card className={styles.panel} as="section" aria-label="Extracted data">
      <PanelTabs label="Extracted data" tabs={[...VIEWS]} selected={view} onSelect={setView}>
        {view !== 'schema' && (
          <span className={styles.label}>
            {changed === 0
              ? 'Same as the original'
              : `${changed} ${changed === 1 ? 'line' : 'lines'} changed from the original`}
          </span>
        )}
      </PanelTabs>
      <div className={styles.body}>
        {view === 'edit' ? (
          <CodeView
            label="Extracted data"
            language="yaml"
            schema={schema}
            value={draft}
            find={find}
            onChange={onChange}
            onPick={onPick}
            autoFocus
          />
        ) : view === 'original' ? (
          <CodeView label="Original extraction" language="yaml" value={original} find={find} onPick={onPick} />
        ) : (
          <CodeView label="Schema" language="json" value={JSON.stringify(schema, null, 2)} />
        )}
      </div>
    </Card>
  )
}
