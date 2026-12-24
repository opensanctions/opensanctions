'use client'

import { ReactNode, useId } from 'react'
import OverlayTrigger from 'react-bootstrap/OverlayTrigger'
import Tooltip from 'react-bootstrap/Tooltip'

/**
 * Say what a value or control stands for, in a tooltip on hover and focus.
 *
 * The one way to explain a code, a shortened value or an icon-only control
 * it takes the place of a `title`, which browsers show late and small.
 */
export default function Hint({
  text,
  children,
}: React.PropsWithChildren<{ text: ReactNode }>) {
  const id = useId()
  return (
    <OverlayTrigger
      placement="bottom"
      delay={{ show: 150, hide: 0 }}
      overlay={<Tooltip id={id}>{text}</Tooltip>}
    >
      {({ ref, ...handlers }) => (
        <span ref={ref} {...handlers}>
          {children}
        </span>
      )}
    </OverlayTrigger>
  )
}
