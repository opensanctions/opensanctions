import { FormControl, InputGroup } from 'react-bootstrap'
import InputGroupText from 'react-bootstrap/InputGroupText'
import { Search } from 'react-bootstrap-icons'

import styles from '@/styles/SearchInput.module.scss'

/**
 * Take a search's text in a field marked by a magnifier.
 *
 * Used by a list's main search, `size="lg"`, and by a dialog that searches its
 * options; `label` names the field for assistive technology.
 */
export default function SearchInput({
  id,
  label,
  placeholder,
  value,
  onChange,
  size,
  autoFocus = false,
  className,
}: {
  /** Tie the field to a visible label's `htmlFor`. */
  id?: string
  label: string
  placeholder?: string
  value: string
  onChange: (value: string) => void
  size?: 'lg'
  /** Take the focus when its dialog opens. */
  autoFocus?: boolean
  className?: string
}) {
  return (
    <InputGroup size={size} className={`${styles.group} ${className ?? ''}`}>
      <InputGroupText className={styles.icon}>
        <Search aria-hidden="true" />
      </InputGroupText>
      <FormControl
        id={id}
        type="search"
        className={styles.input}
        aria-label={label}
        placeholder={placeholder}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        data-autofocus={autoFocus || undefined}
      />
    </InputGroup>
  )
}
