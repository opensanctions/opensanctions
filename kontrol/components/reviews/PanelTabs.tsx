import { CardHeader, Nav } from 'react-bootstrap'

import styles from '@/styles/reviews/Entry.module.scss'

/**
 * Head a panel with the views it can show, as tabs, and anything else that names what is in it.
 *
 * The panel that uses it holds which tab is selected.
 */
export default function PanelTabs<Key extends string>({
  label,
  tabs,
  selected,
  onSelect,
  children,
}: React.PropsWithChildren<{
  label: string
  tabs: { key: Key; label: string; title?: string }[]
  selected: Key
  onSelect: (key: Key) => void
}>) {
  return (
    <CardHeader className={styles.head}>
      <Nav
        variant="underline"
        className={styles.tabs}
        role="tablist"
        aria-label={label}
        activeKey={selected}
        onSelect={(key) => key !== null && onSelect(key as Key)}
      >
        {tabs.map((tab) => (
          <Nav.Link key={tab.key} as="button" type="button" role="tab" eventKey={tab.key} title={tab.title}>
            {tab.label}
          </Nav.Link>
        ))}
      </Nav>
      {children}
    </CardHeader>
  )
}
