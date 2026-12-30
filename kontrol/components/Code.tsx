import Hint from '@/components/Hint'

/**
 * Show an identifier: a code, key, level or email in the code font, never wrapping.
 *
 * `title` names what the code stands for, shown on hover.
 */
export default function Code({
  title,
  children,
}: React.PropsWithChildren<{ title?: string }>) {
  const code = <span className="font-monospace">{children}</span>
  if (!title) return code
  return <Hint text={title}>{code}</Hint>
}
