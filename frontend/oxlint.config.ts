import cloudflare from '@cloudflare/oxlint-config';
import { defineConfig } from 'oxlint';

export default defineConfig({
  extends: [cloudflare],
  env: cloudflare.env,
  ignorePatterns: cloudflare.ignorePatterns,
  rules: {
    // Carried over from the old .oxlintrc.json (the preset already makes rules-of-hooks an error).
    'react/only-export-components': ['warn', { allowConstantExport: true }],

    // Off on purpose. It asks for `.catch((e: unknown) => …)`, a type annotation .js/.jsx files can't
    // have; turn it on if the dashboard moves to TypeScript.
    'typescript/use-unknown-in-catch-callback-variable': 'off',
    // Off on purpose. It renames every `catch (e)` / `(err)`: 9 to `error`, and 10 to `error_` because
    // `error` is already those components' error-message state. Churn that doesn't make anything clearer.
    'unicorn/catch-error-name': 'off',
  },
  overrides: [
    {
      // React event handlers may be async; each one catches its own errors and shows them.
      files: ['**/*.jsx'],
      rules: { 'typescript/no-misused-promises': ['error', { checksVoidReturn: { attributes: false } }] },
    },
  ],
});
