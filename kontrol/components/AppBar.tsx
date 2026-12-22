import Link from 'next/link'

import Hint from '@/components/Hint'
import PlanNav from '@/components/plan/PlanNav'
import styles from '@/styles/AppBar.module.scss'

/**
 * Render the 40px top bar: the mark, each area's entry, and who is signed in, linking to their account.
 *
 * The bar itself knows no area; each area adds its own link or menu here.
 */
export default function AppBar({ name }: { name: string }) {
  return (
    <header className={styles.bar}>
      <Link href="/" className={styles.brand}>
        <img src="https://assets.opensanctions.org/images/nura/logo-icon-color.svg" alt="" />
        kontrol
      </Link>
      <nav className="d-flex align-items-center gap-1" aria-label="Main">
        <PlanNav />
      </nav>
      <div className="ms-auto d-flex align-items-center gap-2">
        <Hint text={name}>
          <Link href="/account" className={styles.avatar} aria-label={`Signed in as ${name}`}>
            {name.charAt(0).toUpperCase()}
          </Link>
        </Hint>
      </div>
    </header>
  )
}
