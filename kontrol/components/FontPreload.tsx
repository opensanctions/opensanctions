/** Preload the body font, for the `<head>` of the root layout. */
export default function FontPreload() {
  return (
    <link
      rel="preload"
      href="https://assets.opensanctions.org/fonts/Mona-Sans.woff2"
      as="font"
      type="font/woff2"
      crossOrigin="anonymous"
    />
  )
}
