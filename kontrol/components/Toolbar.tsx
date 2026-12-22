import styles from '@/styles/Toolbar.module.scss'

type ToolbarProps = {
  title: string
  meta?: React.ReactNode
  children?: React.ReactNode
}

/**
 * Head a view with its title, an optional count or freshness note, and its actions.
 *
 * Use one per view, directly above the list or table it describes.
 */
export default function Toolbar({ title, meta, children }: ToolbarProps) {
  return (
    <div className={styles.toolbar}>
      <h1 className={styles.title}>{title}</h1>
      {meta && <span className={styles.meta}>{meta}</span>}
      {children && <div className={styles.actions}>{children}</div>}
    </div>
  )
}
