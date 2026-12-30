import Link from 'next/link'

import Locked from '@/components/Locked'
import styles from '@/styles/reviews/Entry.module.scss'

/**
 * The strip of actions under a review: undo the edits, mark it accepted, save, skip, or accept and go on.
 *
 * `problem` is why the draft cannot be saved; it shows in the strip and disables what saves. `locked` says why
 * the account may not change reviews at all. Skip is offered only when there is another review to go to.
 */
export default function ReviewActions({
  problem,
  accepted,
  pending = false,
  locked,
  skipHref,
  onAccepted,
  onReset,
  onSave,
  onAcceptNext,
}: {
  problem?: string
  accepted: boolean
  pending?: boolean
  locked?: string
  skipHref?: string
  onAccepted: (accepted: boolean) => void
  onReset: () => void
  onSave: () => void
  onAcceptNext: () => void
}) {
  const blocked = pending || problem !== undefined
  return (
    <div className={styles.strip}>
      <Locked why={locked}>
        <button type="button" className="btn btn-outline-secondary" onClick={onReset} disabled={pending}>
          Reset
        </button>
      </Locked>
      <span className={`text-danger ${styles.problem}`} role="alert">
        {problem}
      </span>
      <Locked why={locked}>
        <div className="d-flex align-items-center gap-2">
          <div className="form-check m-0 me-2">
            <input
              id="review-accepted"
              className="form-check-input"
              type="checkbox"
              checked={accepted}
              onChange={(event) => onAccepted(event.target.checked)}
            />
            <label className="form-check-label" htmlFor="review-accepted">
              Accepted
            </label>
          </div>
          <button type="button" className="btn btn-outline-secondary" onClick={onSave} disabled={blocked}>
            Save <kbd>⌘S</kbd>
          </button>
        </div>
      </Locked>
      {skipHref && (
        <Link href={skipHref} className="btn btn-outline-secondary">
          Skip
        </Link>
      )}
      <Locked why={locked}>
        <button type="button" className="btn btn-primary" onClick={onAcceptNext} disabled={blocked}>
          Accept and next <kbd>⌘↵</kbd>
        </button>
      </Locked>
    </div>
  )
}
