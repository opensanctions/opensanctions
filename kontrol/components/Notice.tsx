/** Put one sentence where a page's content would be, such as why it cannot be shown. */
export default function Notice({ children }: React.PropsWithChildren) {
  return <p className="m-0 p-4 text-body-secondary">{children}</p>
}
