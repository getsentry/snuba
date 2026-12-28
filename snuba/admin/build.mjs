import * as esbuild from 'esbuild';
import { sentryEsbuildPlugin } from '@sentry/esbuild-plugin';

await esbuild.build({
  entryPoints: ['./static/index.tsx'],
  bundle: true,
  outfile: 'dist/bundle.js',
  sourcemap: true, // Source map generation must be turned on
  // Also sets NODE_ENV=production, so React drops its dev checks. `yarn watch`
  // passes --dev to keep them, and the source maps keep traces readable.
  minify: !process.argv.includes('--dev'),
  // Sentry's fonts (Rubik, Roboto Mono) are bundled rather than fetched from a CDN.
  loader: { '.woff2': 'file', '.woff': 'file' },
  assetNames: 'fonts/[name]-[hash]',
  plugins: [
    // Put the Sentry esbuild plugin after all other plugins
    sentryEsbuildPlugin({
      org: process.env.SENTRY_ORGANIZATION,
      project: process.env.SENTRY_PROJECT,

      // Auth tokens can be obtained from https://sentry.io/orgredirect/organizations/:orgslug/settings/auth-tokens/
      authToken: process.env.SENTRY_AUTH_TOKEN,
      telemetry: false,
    }),
  ],
});
