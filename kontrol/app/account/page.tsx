import { headers } from 'next/headers'
import Card from 'react-bootstrap/Card'
import CardBody from 'react-bootstrap/CardBody'
import CardHeader from 'react-bootstrap/CardHeader'

import CopyField from '@/components/CopyField'
import RotateSecret from '@/components/RotateSecret'
import Toolbar from '@/components/Toolbar'
import { hasSecret } from '@/lib/core/accounts'
import { currentAccount } from '@/lib/core/auth'
import { getDb } from '@/lib/core/db'
import { formatTime } from '@/lib/core/format'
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
            <dl className={styles.props}>
              <dt>Signed in as</dt>
              <dd>{account.name}</dd>
              <dt>Roles</dt>
              <dd className="font-monospace">{account.roles.join(', ')}</dd>
              <dt>Account created</dt>
              <dd className="font-monospace">{formatTime(account.created_at)} UTC</dd>
            </dl>
          </CardBody>
        </Card>
        <Card>
          <CardHeader className={styles.header}>API secret</CardHeader>
          <CardBody className={styles.body}>
            <RotateSecret hasSecret={secret} />
            <div className={styles.hint}>
              Send it as a bearer token to <span className="font-monospace">/api/*</span>. Every API action is recorded under your name.
            </div>
            <pre className={styles.example}>{example}</pre>
          </CardBody>
        </Card>
        <Card>
          <CardHeader className={styles.header}>API reference</CardHeader>
          <CardBody className={styles.body}>
            <CopyField label="OpenAPI spec URL" value={`${base}/api/openapi`} />
            <div className={styles.hint}>
              Point agent sessions here: the spec describes the model, workflows and rules as well as the endpoints. It
              needs the secret too.
            </div>
          </CardBody>
        </Card>
      </div>
    </>
  )
}
