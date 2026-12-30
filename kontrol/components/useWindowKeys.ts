'use client'

import { useEffect, useEffectEvent } from 'react'

/**
 * Act on keys pressed anywhere on the page, for a screen worked by keyboard shortcuts.
 *
 * `onKey` is not called for a key typed into a field, a dialog or a menu, nor with a modifier held, so
 * shortcuts never take a key from typing or from the browser. It gets the element the key was pressed on.
 */
export default function useWindowKeys(onKey: (event: KeyboardEvent, target: Element | null) => void): void {
  const handle = useEffectEvent((event: KeyboardEvent) => {
    if (event.metaKey || event.ctrlKey || event.altKey) return
    const target = event.target instanceof Element ? event.target : null
    if (target?.closest('input, textarea, select, [role="dialog"], [role="menu"]')) return
    onKey(event, target)
  })
  // eslint-disable-next-line no-restricted-syntax -- a listener on the window is the one thing only an effect can attach
  useEffect(() => {
    const listener = (event: KeyboardEvent) => handle(event)
    window.addEventListener('keydown', listener)
    return () => window.removeEventListener('keydown', listener)
  }, [])
}
