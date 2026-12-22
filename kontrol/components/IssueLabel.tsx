/** Render a crawler-planning label as a badge in its GitHub colour, or grey when the colour is unknown. */
export default function IssueLabel({ name, color }: { name: string; color?: string }) {
  if (!color) return <span className="badge">{name}</span>
  const [r, g, b] = [0, 2, 4].map((i) => parseInt(color.slice(i, i + 2), 16))
  const light = 0.299 * r + 0.587 * g + 0.114 * b > 150
  return (
    <span className={`badge ${light ? 'badge-on-light' : 'badge-on-dark'}`} style={{ backgroundColor: `#${color}` }}>
      {name}
    </span>
  )
}
