import path from 'node:path'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vitest/config'

const alias = { '@': path.resolve(import.meta.dirname, './') }

export default defineConfig({
  test: {
    projects: [
      {
        // Operations run against Postgres in node.
        resolve: { alias },
        test: {
          name: 'lib',
          include: ['lib/**/*.test.ts', 'app/**/*.test.ts'],
          environment: 'node',
          globalSetup: ['./test/global-setup.ts'],
          setupFiles: ['./test/setup.ts'],
          // Every test file shares the one database the global setup creates.
          fileParallelism: false,
        },
      },
      {
        // Parts render in jsdom and never open the database.
        plugins: [react()],
        resolve: { alias },
        test: {
          name: 'components',
          include: ['components/**/*.test.tsx'],
          environment: 'jsdom',
          setupFiles: ['./test/setup-components.ts'],
        },
      },
    ],
  },
})
