import styles from '@/styles/FilterBar.module.scss'

/**
 * Hold a list's search box, filter menus and active filters in one strip.
 *
 * Use it directly under the view's `Toolbar`; the controls wrap when the window is narrow.
 */
export default function FilterBar({ children }: React.PropsWithChildren) {
  return <div className={styles.bar}>{children}</div>
}
