import styles from '@/styles/Fields.module.scss'

/** Lay out a detail view's header as a grid of labelled values. */
export function Fields({ children }: React.PropsWithChildren) {
  return <dl className={styles.fields}>{children}</dl>
}

/** Show one labelled value in a header grid, with an optional line under it. */
export function Field({
  label,
  sub,
  children,
}: React.PropsWithChildren<{ label: string; sub?: React.ReactNode }>) {
  return (
    <div className={styles.field}>
      <dt>{label}</dt>
      <dd>{children}</dd>
      {sub && <dd className="small text-body-secondary">{sub}</dd>}
    </div>
  )
}
