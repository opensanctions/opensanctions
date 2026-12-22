import AppBar from './AppBar'
import styles from '@/styles/AppShell.module.scss'

/** Frame every page in the app bar and a full-width main column that scrolls on its own. */
export default function AppShell({
  name,
  lastSync,
  unlinked,
  children,
}: Readonly<{ name: string; lastSync: string | null; unlinked: number; children: React.ReactNode }>) {
  return (
    <div className={styles.shell}>
      <AppBar name={name} lastSync={lastSync} unlinked={unlinked} />
      <main className={styles.main}>{children}</main>
    </div>
  )
}
