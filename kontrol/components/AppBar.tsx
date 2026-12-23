import Link from 'next/link'

import type { ShellAccess } from '@/components/AppShell'
import Hint from '@/components/Hint'
import NavLink from '@/components/NavLink'
import PlanNav from '@/components/plan/PlanNav'
import styles from '@/styles/AppBar.module.scss'

/**
 * Render the 40px top bar: the mark, each area's entry, and who is signed in, linking to their account.
 *
 * The bar itself knows no area; each area adds its own link or menu here, for accounts that may read it.
 */
export default function AppBar({ name, plan, reviews, positions, resolver, accounts }: ShellAccess) {
  return (
    <header className={styles.bar}>
      <Link href="/" className={styles.brand}>
        <img src="https://assets.opensanctions.org/images/nura/logo-icon-color.svg" alt="" />
        kontrol
      </Link>
      <nav className="d-flex align-items-center gap-1" aria-label="Main">
        {plan && <PlanNav />}
        {reviews && <NavLink href="/reviews">Reviews</NavLink>}
        {positions && <NavLink href="/positions">Positions</NavLink>}
        {resolver && <NavLink href="/resolver">Resolver</NavLink>}
        {accounts && <NavLink href="/accounts">Accounts</NavLink>}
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
