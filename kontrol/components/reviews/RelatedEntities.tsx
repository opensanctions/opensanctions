'use client'

import { useState } from 'react'
import { Card } from 'react-bootstrap'
import { BoxArrowUpRight } from 'react-bootstrap-icons'

import PanelTabs from '@/components/reviews/PanelTabs'
import { shortKey } from '@/lib/reviews/display'
import styles from '@/styles/reviews/Entry.module.scss'

const ENTITY_URL = 'https://www.opensanctions.org/entities/'

/** Show the entities a crawler made from a review, each as the website's own preview of it. */
export default function RelatedEntities({ ids }: { ids: string[] }) {
  const [selected, setSelected] = useState(ids[0])
  return (
    <Card className={`${styles.panel} ${styles.related}`} as="section" aria-label="Related entities">
      <PanelTabs
        label="Related entities"
        tabs={ids.map((id) => ({ key: id, label: shortKey(id), title: id }))}
        selected={selected}
        onSelect={setSelected}
      >
        <span className={styles.label}>{ids.length === 1 ? 'Related entity' : 'Related entities'}</span>
        <a
          className="btn btn-outline-secondary btn-sm text-nowrap"
          href={`${ENTITY_URL}${encodeURIComponent(selected)}/`}
          target="_blank"
          rel="noopener noreferrer"
        >
          Open on opensanctions.org <BoxArrowUpRight aria-hidden="true" />
        </a>
      </PanelTabs>
      <div className={styles.body}>
        <iframe
          key={selected}
          className={styles.frame}
          src={`${ENTITY_URL}preview/${encodeURIComponent(selected)}/`}
          title={`Entity ${selected}`}
        />
      </div>
    </Card>
  )
}
