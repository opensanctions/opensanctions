import AppBar from './AppBar'
import styles from '@/styles/AppShell.module.scss'

/** Frame every page in the app bar and a full-width main column that scrolls on its own. */
export default function AppShell({
  email,
  lastSync,
  unlinked,
  children,
}: Readonly<{ email: string; lastSync: string | null; unlinked: number; children: React.ReactNode }>) {
  return (
    <div className={styles.shell}>
      <AppBar email={email} lastSync={lastSync} unlinked={unlinked} />
      <main className={styles.main}>{children}</main>
    </div>
  )
}
