import { headers } from 'next/headers'
import Card from 'react-bootstrap/Card'
import CardBody from 'react-bootstrap/CardBody'
import CardHeader from 'react-bootstrap/CardHeader'

import CopyField from '@/components/CopyField'
import Toolbar from '@/components/Toolbar'
import { currentUser } from '@/lib/core/auth'
import { formatTime } from '@/lib/core/format'
import styles from '@/styles/Account.module.scss'

function mask(token: string): string {
  return `${token.slice(0, 4)}••••••••${token.slice(-4)}`
}

export default async function AccountPage() {
  const user = await currentUser()
  if (!user) return null
  const head = await headers()
  const base = `${head.get('x-forwarded-proto') ?? 'http'}://${head.get('host')}`
  const example = `curl -H "Authorization: Bearer $KONTROL_TOKEN" \\\n  "${base}/api/plan/sources?q=amlc"`

  return (
    <>
      <Toolbar title="Account" />
      <div className={styles.column}>
        <Card>
          <CardBody>
            <dl className={styles.props}>
              <dt>Signed in as</dt>
              <dd>{user.email}</dd>
              <dt>Account created</dt>
              <dd className="font-monospace">{formatTime(user.created_at)} UTC</dd>
            </dl>
          </CardBody>
        </Card>
        <Card>
          <CardHeader className={styles.header}>API token</CardHeader>
          <CardBody className={styles.body}>
            <CopyField label="API token" value={user.api_token} display={mask(user.api_token)} />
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
              needs the token too.
            </div>
          </CardBody>
        </Card>
      </div>
    </>
  )
}
