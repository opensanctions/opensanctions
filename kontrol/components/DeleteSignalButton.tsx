'use client'

import { useState, useTransition } from 'react'

import Icon from './Icon'
import { deleteSignalAction } from '@/app/plan/actions'
import styles from '@/styles/Customers.module.scss'

/** Delete one signal straight away; the source's history keeps a record of it. */
export default function DeleteSignalButton({ id, source }: { id: number; source: string }) {
  const [pending, startTransition] = useTransition()
  const [error, setError] = useState<string>()
  return (
    <button
      type="button"
      className={`btn btn-sm ${styles.delete}`}
      aria-label={`Delete signal for ${source}`}
      title={error ?? 'Delete signal'}
      disabled={pending}
      onClick={() =>
        startTransition(async () => {
          setError((await deleteSignalAction(id)).error)
        })
      }
    >
      <Icon name="trash" className={styles.deleteIcon} />
    </button>
  )
}
