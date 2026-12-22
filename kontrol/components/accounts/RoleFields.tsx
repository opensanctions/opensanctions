'use client'

import { ADMIN, ROLES, ROLE_GROUPS } from '@/lib/core/authz'
import styles from '@/styles/accounts/Accounts.module.scss'

/** Pick an account's roles, grouped by what they are for and each with what it allows; a job cannot take `admin`. */
export default function RoleFields({
  kind,
  value,
  onChange,
}: {
  kind: 'user' | 'job'
  value: string[]
  onChange: (roles: string[]) => void
}) {
  return (
    <div>
      {ROLE_GROUPS.map(({ group, roles }) => (
        <div key={group} className={styles.group} role="group" aria-label={group}>
          <span className={styles.groupName}>{group}</span>
          <div>
            {roles.map((role) => {
              const barred = kind === 'job' && role === ADMIN
              return (
                <label key={role} className={styles.role}>
                  <input
                    type="checkbox"
                    className="form-check-input m-0"
                    checked={value.includes(role)}
                    disabled={barred}
                    onChange={(event) =>
                      onChange(event.target.checked ? [...value, role] : value.filter((held) => held !== role))
                    }
                  />
                  <span className={styles.code}>{role}</span>
                  <span className="text-body-secondary">{barred ? 'A job cannot be an admin.' : ROLES[role].note}</span>
                </label>
              )
            })}
          </div>
        </div>
      ))}
    </div>
  )
}
