import { defineConfig, globalIgnores } from 'eslint/config'
import nextVitals from 'eslint-config-next/core-web-vitals'

const eslintConfig = defineConfig([
  ...nextVitals,
  // Override default ignores of eslint-config-next.
  globalIgnores([
    // Default ignores of eslint-config-next:
    '.next/**',
    'out/**',
    'build/**',
    'next-env.d.ts',
  ]),
  {
    files: ['**/*.{js,jsx,ts,tsx}'],
    rules: {
      '@next/next/no-img-element': 'off',
      "react-hooks/error-boundaries": "off",
    }
  },
  {
    // The state model of AGENTS.md: no effects, and the view changes by links.
    files: ['app/**/*.{ts,tsx}', 'components/**/*.{ts,tsx}'],
    rules: {
      'no-restricted-syntax': [
        'error',
        {
          selector: 'CallExpression[callee.name=/^use(Layout)?Effect$/]',
          message: 'No effects: derive in render and react in event handlers. See "State" in AGENTS.md.',
        },
        {
          selector: "CallExpression[callee.property.name='push'][callee.object.name='router']",
          message: 'Change the view with a <Link>, not router.push. See "State" in AGENTS.md.',
        },
      ],
    },
  }
])

export default eslintConfig
