'use client'

import { useState } from 'react'
import { Check, Copy } from 'react-bootstrap-icons'

import Hint from '@/components/Hint'

/** Copy an ID from beside where it is shown; `className` is the button's look where the default is too loud. */
export default function CopyId({
  id,
  className = 'btn btn-sm btn-outline-secondary',
}: {
  id: string
  className?: string
}) {
  const [copied, setCopied] = useState(false)
  async function copy() {
    await navigator.clipboard.writeText(id)
    setCopied(true)
    setTimeout(() => setCopied(false), 1500)
  }
  return (
    <Hint text={copied ? 'Copied' : 'Copy ID'}>
      <button type="button" className={className} aria-label={`Copy ${id}`} onClick={copy}>
        {copied ? <Check aria-hidden="true" /> : <Copy aria-hidden="true" />}
      </button>
    </Hint>
  )
}
