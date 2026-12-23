'use client'

import { useState } from 'react'
import { ModalBody, ModalFooter } from 'react-bootstrap'

import Dialog from '@/components/Dialog'
import useWindowKeys from '@/components/useWindowKeys'
import { TOPICS } from '@/lib/positions/topics'
import styles from '@/styles/positions/Positions.module.scss'

function Key({ keys, children }: React.PropsWithChildren<{ keys: string[] }>) {
  return (
    <div className="d-flex align-items-center gap-2 py-1">
      {keys.map((key) => (
        <kbd key={key}>{key}</kbd>
      ))}
      {children}
    </div>
  )
}

/** List the keys of the positions table, from a button in its toolbar or on `?`. */
export default function ShortcutsHelp({ topicLabels }: { topicLabels: Record<string, string> }) {
  const [open, setOpen] = useState(false)
  useWindowKeys((event) => {
    if (event.key !== '?') return
    event.preventDefault()
    setOpen(true)
  })

  return (
    <>
      <button type="button" className="btn btn-outline-secondary" onClick={() => setOpen(true)}>
        Shortcuts <kbd>?</kbd>
      </button>
      {open && (
        <Dialog title="Keyboard shortcuts" size="lg" onHide={() => setOpen(false)}>
          <ModalBody className={styles.keys}>
            <div>
              <h2 className="small fw-semibold text-body-secondary mb-1">Move</h2>
              <Key keys={['J', '↓']}>Next position</Key>
              <Key keys={['K', '↑']}>Previous position</Key>
              <Key keys={['↵']}>Open in Wikidata, or OpenSanctions</Key>
              <Key keys={['/']}>Search</Key>
              <h2 className="small fw-semibold text-body-secondary mt-3 mb-1">PEP status</h2>
              <Key keys={['X']}>Switch yes and no</Key>
              <Key keys={['U']}>Pending</Key>
            </div>
            {(['scope', 'role'] as const).map((kind) => (
              <div key={kind}>
                <h2 className="small fw-semibold text-body-secondary mb-1">{kind === 'scope' ? 'Scope, one at most' : 'Role'}</h2>
                {TOPICS.filter((topic) => topic.kind === kind).map((topic) => (
                  <Key key={topic.code} keys={[topic.key]}>
                    {topicLabels[topic.code] ?? topic.code}
                  </Key>
                ))}
              </div>
            ))}
          </ModalBody>
          <ModalFooter className="justify-content-start text-body-secondary">
            Keys act on the selected row and save at once.
          </ModalFooter>
        </Dialog>
      )}
    </>
  )
}
