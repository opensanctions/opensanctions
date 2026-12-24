'use client'

import { useState, useTransition } from 'react'

import { acceptNextAction, saveReviewAction } from '@/app/reviews/actions'
import ExtractionPanel from '@/components/reviews/ExtractionPanel'
import RelatedEntities from '@/components/reviews/RelatedEntities'
import ReviewActions from '@/components/reviews/ReviewActions'
import SourcePanel from '@/components/reviews/SourcePanel'
import { readDraft, toYaml } from '@/lib/reviews/draft'
import type { Review } from '@/lib/reviews/schemas'
import styles from '@/styles/reviews/Entry.module.scss'

/**
 * Work on one review: read its source document, correct the extraction beside it, and save or accept it.
 *
 * It holds the draft until it is saved; the page gives it a new `key` when the review changes, which starts it
 * again from what was saved. A value clicked in the extraction is marked in the source, and text selected in the
 * source is marked in the extraction. Cmd/Ctrl+S saves and Cmd/Ctrl+Enter accepts and goes on, from anywhere on
 * the screen, the editor included; the editor has the focus when the review opens.
 */
export default function ReviewEntry({
  review,
  skipHref,
  locked,
}: {
  review: Review
  /** The account's next review to do, when there is another. */
  skipHref?: string
  locked?: string
}) {
  const original = toYaml(review.original_extraction)
  const [draft, setDraft] = useState(() => toYaml(review.extracted_data))
  const [accepted, setAccepted] = useState(review.accepted)
  const [inSource, setInSource] = useState<string>()
  const [inExtraction, setInExtraction] = useState<string>()
  const [failure, setFailure] = useState<string>()
  const [pending, startTransition] = useTransition()

  const read = readDraft(review.extraction_schema, draft)
  const problem = read.data === undefined ? read.problems[0] : failure
  const send = (action: typeof saveReviewAction, changes: { accepted?: boolean }) => {
    const data = read.data
    if (locked || pending || data === undefined) return
    startTransition(async () => {
      const { error } = await action(review.dataset, review.key, { extracted_data: data, ...changes })
      setFailure(error)
    })
  }
  const save = () => send(saveReviewAction, { accepted })
  const acceptNext = () => send(acceptNextAction, {})

  return (
    <div
      className={styles.entry}
      // A click anywhere in the entry leaves the focus inside it, so the shortcuts work after reading the source.
      tabIndex={-1}
      onClick={(event) => {
        if (!event.currentTarget.contains(document.activeElement)) event.currentTarget.focus()
      }}
      // Captured on the way down, so the editor never takes these keys for its own.
      onKeyDownCapture={(event) => {
        if (!(event.metaKey || event.ctrlKey) || event.altKey) return
        const act = event.key === 'Enter' ? acceptNext : event.key.toLowerCase() === 's' ? save : null
        if (!act) return
        event.preventDefault()
        event.stopPropagation()
        act()
      }}
    >
      <div className={styles.panes}>
        <div className={styles.column}>
          <SourcePanel review={review} find={inSource} onSelect={setInExtraction} />
          {review.related_entities.length > 0 && <RelatedEntities ids={review.related_entities} />}
        </div>
        <div className={styles.column}>
          <ExtractionPanel
            draft={draft}
            original={original}
            schema={review.extraction_schema}
            find={inExtraction}
            onChange={locked ? undefined : (next) => (setDraft(next), setFailure(undefined))}
            onPick={setInSource}
          />
        </div>
      </div>
      <ReviewActions
        problem={problem}
        accepted={accepted}
        pending={pending}
        locked={locked}
        skipHref={skipHref}
        onAccepted={setAccepted}
        onReset={() => (setDraft(original), setFailure(undefined))}
        onSave={save}
        onAcceptNext={acceptNext}
      />
    </div>
  )
}
