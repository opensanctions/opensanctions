'use client'

import { useId, useSyncExternalStore } from 'react'
import { Modal, ModalHeader, ModalTitle } from 'react-bootstrap'

const noSubscription = () => () => {}

// The Modal's own focusing runs as it mounts, and React's dev double mount hands
// focus back to the button that opened it; so a dialog focuses once it is shown.
function focusField(dialog: HTMLElement): void {
  (dialog.querySelector<HTMLElement>('[data-autofocus]') ?? dialog).focus()
}

/**
 * Open a dialog over the page: a title, an optional subject, and its body and footer.
 *
 * Every dialog is one of these, so the Modal's quirks are handled once:
 * - once shown, it focuses the field marked `data-autofocus`, else itself
 * - a dialog a URL opens renders once the page runs in the browser, since on the
 *   server its portal has nowhere to go.
 *
 * `locked` keeps it open until its own button closes it, for something that must
 * not be dismissed by a stray click, such as a secret shown once.
 */
export default function Dialog({
  title,
  subject,
  size,
  locked = false,
  onHide,
  children,
}: React.PropsWithChildren<{
  title: React.ReactNode
  subject?: string
  size?: 'lg' | 'xl'
  locked?: boolean
  onHide: () => void
}>) {
  const titleId = useId()
  const inBrowser = useSyncExternalStore(
    noSubscription,
    () => true,
    () => false,
  )
  if (!inBrowser) return null
  return (
    <Modal
      show
      size={size}
      onHide={onHide}
      backdrop={locked ? 'static' : true}
      keyboard={!locked}
      aria-labelledby={titleId}
      autoFocus={false}
      onEntered={focusField}
    >
      <ModalHeader closeButton={!locked}>
        <ModalTitle id={titleId}>{title}</ModalTitle>
        {subject && (
          <span className="ms-2 font-monospace text-body-secondary">
            {subject}
          </span>
        )}
      </ModalHeader>
      {children}
    </Modal>
  )
}
