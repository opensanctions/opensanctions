'use client'

import { useState, useTransition } from 'react'
import { Button } from 'react-bootstrap'

import Hint from '@/components/Hint'

/**
 * Settle a stub from the linking queue: run the action and, when it is refused, say why beside the button.
 *
 * `locked` says why the account may not do it; `hint` what the button will do.
 */
export default function StubButton({
  action,
  variant,
  hint,
  locked,
  children,
}: React.PropsWithChildren<{
  action: () => Promise<{ error?: string }>
  variant: 'primary' | 'outline-secondary'
  hint?: string
  locked?: string
}>) {
  const [pending, startTransition] = useTransition()
  const [error, setError] = useState<string>()
  const button = (
    <Button
      size="sm"
      variant={variant}
      disabled={pending || locked !== undefined}
      onClick={() =>
        startTransition(async () => {
          setError((await action()).error)
        })
      }
    >
      {children}
    </Button>
  )
  return (
    <span className="d-inline-flex align-items-center gap-2">
      {error && (
        <span role="alert" className="small text-danger">
          {error}
        </span>
      )}
      {locked || hint ? <Hint text={locked ?? hint!}>{button}</Hint> : button}
    </span>
  )
}
