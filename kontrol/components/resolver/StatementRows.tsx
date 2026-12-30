import Hint from '@/components/Hint'
import { IdLink } from '@/components/resolver/parts'
import { formatDay } from '@/lib/core/format'
import type { StatementRow } from '@/lib/resolver/display'
import styles from '@/styles/resolver/Resolver.module.scss'

/**
 * List one record's statements under its line: property, value, language, schema, dataset, and the days each was
 * first and last seen.
 *
 * The rows carry no header: they are context for the line above, whose columns are about the decision.
 */
export default function StatementRows({ id, statements }: { id: string; statements: StatementRow[] }) {
  return (
    <table className={styles.statements} aria-label={`Statements of ${id}`}>
      <tbody>
        {statements.map((statement) => (
          <tr key={statement.id}>
            <td className={`font-monospace ${styles.prop}`}>{statement.label}</td>
            <td>
              {statement.prop_type === 'entity' ? (
                <IdLink id={statement.value} />
              ) : statement.original_value !== null && statement.original_value !== statement.value ? (
                <Hint text={`Source: ${statement.original_value}`}>
                  <span className={styles.cleaned}>{statement.value}</span>
                </Hint>
              ) : (
                statement.value
              )}
            </td>
            <td className={`font-monospace ${styles.lang}`}>{statement.lang}</td>
            <td className={`font-monospace ${styles.schema} ${styles.quiet}`}>{statement.schema}</td>
            <td className={`font-monospace ${styles.dataset} ${styles.quiet}`}>{statement.dataset}</td>
            <td className={`font-monospace ${styles.seen}`}>
              {statement.first_seen && formatDay(statement.first_seen)}
              {statement.first_seen && statement.last_seen && ' – '}
              {statement.last_seen && formatDay(statement.last_seen)}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  )
}
