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
    curly: 'off',
    'react/button-has-type': 'off',
    'typescript/no-misused-promises': 'off',
    'unicorn/catch-error-name': 'off',
    'unicorn/numeric-separators-style': 'off',
    'typescript/no-floating-promises': 'off',
    'typescript/use-unknown-in-catch-callback-variable': 'off',
    'unicorn/prefer-at': 'off',
    'react/no-unescaped-entities': 'off',
    'typescript/require-array-sort-compare': 'off',
  },
});
