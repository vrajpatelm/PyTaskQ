import cloudflare from '@cloudflare/oxlint-config';
import { defineConfig } from 'oxlint';

export default defineConfig({
  extends: [cloudflare],
  env: cloudflare.env,
  ignorePatterns: cloudflare.ignorePatterns,
  rules: {
    // Carried over from the old .oxlintrc.json (the preset already makes rules-of-hooks an error).
    'react/only-export-components': ['warn', { allowConstantExport: true }],

    // Temporarily off while migrating to the preset: each gets its own commit (fixed, or kept off with a reason).
    'unicorn/catch-error-name': 'off',
    'typescript/use-unknown-in-catch-callback-variable': 'off',
  },
  overrides: [
    {
      // React event handlers may be async; each one catches its own errors and shows them.
      files: ['**/*.jsx'],
      rules: { 'typescript/no-misused-promises': ['error', { checksVoidReturn: { attributes: false } }] },
    },
  ],
});
