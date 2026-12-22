import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  reactCompiler: true,
  async headers() {
    return [{ source: "/:path*", headers: [{ key: "X-Frame-Options", value: "DENY" }] }];
  },
  sassOptions: {
    /* Suppress the UTF-8 BOM Sass prepends to output containing non-ASCII
       characters. postcss >= 8.5.24 preserves the BOM instead of dropping it,
       and Turbopack's CSS parser then fails on the compiled globals.scss with
       "Unexpected token AtKeyword". */
    charset: false,
    quietDeps: true,
    silenceDeprecations: [
      /* Until bootstrap migrates _variables.scss to @use.
         https://github.com/twbs/bootstrap/issues/40962 */
      "import",
      /* Until next.js adds experimental support for new SASS API
         or stable support no sooner than NextJS 16
         https://github.com/vercel/next.js/issues/71638 */
      "legacy-js-api",
    ],
  },
};

export default nextConfig;
