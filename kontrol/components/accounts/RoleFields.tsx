'use client'

import { ListGroup, ListGroupItem } from 'react-bootstrap'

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
      {ROLE_GROUPS.map(({ group, roles }, index) => (
        <div key={group} className={`${styles.group} ${index > 0 ? 'border-top' : ''}`} role="group" aria-label={group}>
          <span className={`${styles.groupName} fw-semibold text-body-secondary`}>{group}</span>
          <ListGroup variant="flush">
            {roles.map((role) => {
              const barred = kind === 'job' && role === ADMIN
              return (
                <ListGroupItem key={role} as="label" action className={styles.role}>
                  <input
                    type="checkbox"
                    className="form-check-input m-0"
                    checked={value.includes(role)}
                    disabled={barred}
                    onChange={(event) =>
                      onChange(event.target.checked ? [...value, role] : value.filter((held) => held !== role))
                    }
                  />
                  <span className="font-monospace fw-semibold text-body">{role}</span>
                  <span className="text-body-secondary">{barred ? 'A job cannot be an admin.' : ROLES[role].note}</span>
                </ListGroupItem>
              )
            })}
          </ListGroup>
        </div>
      ))}
    </div>
  )
}
