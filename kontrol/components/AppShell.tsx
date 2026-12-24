import AppBar from './AppBar'
import styles from '@/styles/AppShell.module.scss'

export interface ShellAccess {
  name: string
  /** Whether the account reads planning, and so gets its menu. */
  plan: boolean
  /** Whether the account reads reviews, and so gets that entry. */
  reviews: boolean
  /** Whether the account reads positions, and so gets that entry. */
  positions: boolean
  /** Whether the account reads the resolver, and so gets that entry. */
  resolver: boolean
  /** Whether the account manages accounts, and so gets that entry. */
  accounts: boolean
}

/** Frame every page in the app bar and a full-width main column that scrolls on its own. */
export default function AppShell({ children, ...access }: React.PropsWithChildren<ShellAccess>) {
  return (
    <div className={styles.shell}>
      <AppBar {...access} />
      <main className={styles.main}>{children}</main>
    </div>
  )
}
