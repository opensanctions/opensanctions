/** Say that a value is absent, in the muted word that fits: none, unknown, top level. */
export default function Missing({ children }: React.PropsWithChildren) {
  return <span className="fst-italic text-body-tertiary">{children}</span>
}
