import { extractionBits } from '@/lib/reviews/display'
import styles from '@/styles/reviews/Reviews.module.scss'

/** Show an extraction in a list row: each field that says something, its name before its value, on two lines at most. */
export default function ExtractionBits({ data }: { data: unknown }) {
  return (
    <span className={styles.bits}>
      {extractionBits(data).map((bit, index) => (
        <span key={index}>
          <span className="font-monospace text-body-secondary">{bit.label}</span> {bit.value}{' '}
        </span>
      ))}
    </span>
  )
}
