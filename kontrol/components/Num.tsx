import Missing from '@/components/Missing'
import { formatCount } from '@/lib/core/format'
import styles from '@/styles/Num.module.scss'

/**
 * Show a count or amount with grouped thousands and figures that line up in columns.
 *
 * A null value is absent, and says so with `missing`: "unknown" by default, or the
 * word that fits, such as "none" for a limit that is not set.
 */
export default function Num({
  value,
  missing = 'unknown',
}: {
  value: number | null
  missing?: string
}) {
  if (value === null) return <Missing>{missing}</Missing>
  return <span className={styles.num}>{formatCount(value)}</span>
}
