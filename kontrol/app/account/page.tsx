import { headers } from 'next/headers'
import { Card, CardBody, CardHeader } from 'react-bootstrap'

import Code from '@/components/Code'
import CopyField from '@/components/CopyField'
import { Field, Fields } from '@/components/Fields'
import RotateSecret from '@/components/RotateSecret'
import Stamp from '@/components/Stamp'
import Toolbar from '@/components/Toolbar'
import { hasSecret } from '@/lib/core/accounts'
import { SECRET_IDLE_DAYS, currentAccount } from '@/lib/core/auth'
import { ROLES } from '@/lib/core/authz'
import { getDb } from '@/lib/core/db'
import styles from '@/styles/Account.module.scss'

export default async function AccountPage() {
  const account = await currentAccount()
  if (!account) return null
  const secret = await hasSecret(getDb(), account.id)
  const head = await headers()
  const base = `${head.get('x-forwarded-proto') ?? 'http'}://${head.get('host')}`
  const example = `curl -H "Authorization: Bearer $KONTROL_SECRET" \\\n  "${base}/api/plan/sources?q=amlc"`

  return (
    <>
      <Toolbar title="Account" />
      <div className={styles.column}>
        <Card>
          <CardBody>
            <Fields>
              <Field label="Signed in as">{account.name}</Field>
              <Field label="Roles">
                {account.roles.map((role) => (
                  <div key={role}>
                    <Code>{role}</Code> <span className="text-body-secondary">{ROLES[role]?.note}</span>
                  </div>
                ))}
              </Field>
              <Field label="Account created">
                <Stamp at={account.created_at} />
              </Field>
            </Fields>
          </CardBody>
        </Card>
        <Card>
          <CardHeader>API secret</CardHeader>
          <CardBody className="d-flex flex-column gap-3">
            <RotateSecret hasSecret={secret} />
            <div className="small text-body-secondary">
              Send it as a bearer token to <Code>/api/*</Code>. Every API action is recorded under your name. The secret
              stops working when you have not opened kontrol for {SECRET_IDLE_DAYS} days, and works again once you do.
            </div>
            <pre className={styles.example}>{example}</pre>
          </CardBody>
        </Card>
        <Card>
          <CardHeader>API reference</CardHeader>
          <CardBody className="d-flex flex-column gap-3">
            <CopyField label="OpenAPI spec URL" value={`${base}/api/openapi`} />
            <div className="small text-body-secondary">
              Point agent sessions here: the spec describes the model, workflows and rules as well as the endpoints. It
              needs the secret too.
            </div>
          </CardBody>
        </Card>
      </div>
    </>
  )
}
