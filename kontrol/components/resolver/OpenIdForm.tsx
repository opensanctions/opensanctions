import styles from '@/styles/resolver/Resolver.module.scss'

/**
 * Take an ID and open the entity it belongs to.
 *
 * It is a plain form, so the ID lands in the URL of the resolver's entry page, which sends the reader on.
 */
export default function OpenIdForm({ label, value }: { label: string; value?: string }) {
  return (
    <form action="/resolver" method="get" role="search" className={styles.open}>
      <input
        name="id"
        className="form-control font-monospace"
        aria-label={label}
        placeholder={label}
        defaultValue={value}
        autoComplete="off"
        spellCheck={false}
        required
      />
      <button type="submit" className="btn btn-primary">
        Open
      </button>
    </form>
  )
}
