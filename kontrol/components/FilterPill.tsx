import Link from 'next/link'
import { X } from 'react-bootstrap-icons'

import Hint from '@/components/Hint'
import styles from '@/styles/FilterPill.module.scss'

/** Show a filter that is set on a list, with a link to the list without it. */
export default function FilterPill({
  name,
  removeHref,
  children,
}: React.PropsWithChildren<{ name: string; removeHref: string }>) {
  return (
    <span className={styles.pill}>
      {name}: <strong className={styles.value}>{children}</strong>
      <Hint text="Remove filter">
        <Link
          href={removeHref}
          className={styles.remove}
          aria-label={`Remove ${name.toLowerCase()} filter`}
        >
          <X aria-hidden="true" />
        </Link>
      </Hint>
    </span>
  )
}
