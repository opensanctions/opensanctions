'use client'

import { useState } from 'react'

/** Show a read-only value with a button that copies it, optionally displaying a masked form instead. */
export default function CopyField({ value, display, label }: { value: string; display?: string; label: string }) {
  const [copied, setCopied] = useState(false)
  async function copy() {
    await navigator.clipboard.writeText(value)
    setCopied(true)
    setTimeout(() => setCopied(false), 1500)
  }
  return (
    <div className="d-flex align-items-center gap-2">
      <input className="form-control font-monospace" aria-label={label} readOnly value={display ?? value} />
      <button className="btn btn-outline-secondary" type="button" onClick={copy}>
        {copied ? 'Copied' : 'Copy'}
      </button>
    </div>
  )
}
