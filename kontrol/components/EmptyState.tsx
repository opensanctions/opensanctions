/** Say that a list or tab has nothing to show, with an optional line on why or what to try. */
export default function EmptyState({
  title,
  children,
}: React.PropsWithChildren<{ title: string }>) {
  return (
    <div className="d-flex flex-column align-items-center gap-1 p-6 text-center text-body-secondary">
      <strong className="text-body">{title}</strong>
      {children && <span>{children}</span>}
    </div>
  )
}
