import { Table } from 'react-bootstrap'

import styles from '@/styles/DataTable.module.scss'

/**
 * Lay out rows of data the way: muted header cells, one-line rows.
 *
 * A `list` names a resource per row: its first column is the widest and bold, and
 * rows highlight on hover. A `log` is denser and plain, for facts and records read
 * in bulk.
 */
/** The class of a row's last cell, and its header, when it holds only the row's action button. */
export const actionsCell = styles.actions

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
