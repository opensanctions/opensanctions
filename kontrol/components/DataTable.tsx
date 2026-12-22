import { Table } from 'react-bootstrap'

import styles from '@/styles/DataTable.module.scss'

/**
 * Lay out rows of data the way: muted header cells, one-line rows.
 *
 * A `list` names a resource per row: its first column is the widest and bold, and
 * rows highlight on hover. A `log` is denser and plain, for facts and records read
 * in bulk.
 */
export default function DataTable({
  kind = 'list',
  children,
}: React.PropsWithChildren<{ kind?: 'list' | 'log' }>) {
  return (
    <Table
      hover={kind === 'list'}
      size={kind === 'log' ? 'sm' : undefined}
      className={kind === 'list' ? styles.list : styles.log}
    >
      {children}
    </Table>
  )
}
