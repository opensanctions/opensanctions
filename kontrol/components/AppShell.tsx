import AppBar from './AppBar'
import styles from '@/styles/AppShell.module.scss'

/** Frame every page in the app bar and a full-width main column that scrolls on its own. */
export default function AppShell({ name, children }: React.PropsWithChildren<{ name: string }>) {
  return (
    <div className={styles.shell}>
      <AppBar name={name} />
      <main className={styles.main}>{children}</main>
    </div>
  )
}
