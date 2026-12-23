import styles from '@/styles/resolver/Resolver.module.scss'

/**
 * Take an ID and open the entity it belongs to.
 *
 * It is a plain form, so the ID lands in the URL of the resolver's entry page, which sends the reader on. Enter
 * submits it; `button` adds a button for where the box is the page's main control.
 */
export default function OpenIdForm({ label, value, button = false }: { label: string; value?: string; button?: boolean }) {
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
      {button && (
        <button type="submit" className="btn btn-primary">
          Open
        </button>
      )}
    </form>
  )
}
