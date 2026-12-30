'use client'

import { useRouter } from 'next/navigation'
import { useState, useTransition } from 'react'

/**
 * Keep a search box's text in the URL as the user types.
 *
 * Returns the text to show and the change handler. Each change replaces the URL with
 * `hrefFor` of the trimmed text, without adding history or scrolling, so the server
 * renders the matching list and the view stays linkable.
 */
export default function useUrlQuery(
  q: string | undefined,
  hrefFor: (q: string | undefined) => string,
): [string, (next: string) => void] {
  const router = useRouter()
  const [query, setQuery] = useState(q ?? '')
  const [searching, startTransition] = useTransition()

  // Adopt the URL only when it changed from outside the box (back button); while our
  // own navigation is in flight, an older query can land and must not overwrite newer typing.
  const [seenQ, setSeenQ] = useState(q)
  if (seenQ !== q && !searching) {
    setSeenQ(q)
    if ((q ?? '') !== query.trim()) setQuery(q ?? '')
  }

  const change = (next: string) => {
    setQuery(next)
    if (next.trim() === query.trim()) return
    startTransition(() =>
      router.replace(hrefFor(next.trim() || undefined), { scroll: false }),
    )
  }
  return [query, change]
}
