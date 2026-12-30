import Hint from '@/components/Hint'

/**
 * Show a control the signed-in account may not use: disabled, with a hint saying which role it needs.
 *
 * Wrap any control that writes and pass `why` when the account lacks the permission; without `why` the control
 * is rendered as it is. The server refuses the action either way.
 */
export default function Locked({ why, children }: React.PropsWithChildren<{ why?: string }>) {
  if (!why) return children
  return (
    <Hint text={why}>
      <fieldset disabled aria-label={why} className="d-inline-block m-0 p-0 border-0">
        {children}
      </fieldset>
    </Hint>
  )
}
