import styles from '@/styles/Frame.module.scss'

/** Box a table with what belongs to it, such as its empty state and pager, in one hairline frame. */
export default function Frame({ children }: React.PropsWithChildren) {
  return <div className={styles.frame}>{children}</div>
}
