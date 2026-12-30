'use client'

import { useState, useTransition } from 'react'
import { Button } from 'react-bootstrap'
import { Trash } from 'react-bootstrap-icons'

import { deleteSignalAction } from '@/app/plan/actions'
import Hint from '@/components/Hint'

/** Delete one signal straight away; the source's history keeps a record of it. */
export default function DeleteSignalButton({ id, source, locked }: { id: number; source: string; locked?: string }) {
  const [pending, startTransition] = useTransition()
  const [error, setError] = useState<string>()
  return (
    <Hint text={locked ?? error ?? 'Delete signal'}>
      <Button
        size="sm"
        variant="outline-secondary"
        className="border-0"
        aria-label={`Delete signal for ${source}`}
        disabled={pending || locked !== undefined}
        onClick={() =>
          startTransition(async () => {
            setError((await deleteSignalAction(id)).error)
          })
        }
      >
        <Trash aria-hidden="true" />
      </Button>
    </Hint>
  )
}
