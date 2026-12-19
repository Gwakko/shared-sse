// Bundle size report + budget: bundles each built entry the way an app would (minified, tree-shaken,
// framework peers external) and gzips it. Fails when one exceeds its budget, so a feature that quietly
// doubles the client cost is noticed in CI.   node scripts/size.mjs   (needs `npm run build` first)
import { build } from 'esbuild';
import { gzipSync } from 'node:zlib';

// gzip bytes. Roomy on purpose (~15 % over today): the point is to catch jumps, not to police single lines.
const BUDGET = {
  'dist/index.js': 20_500,
  'dist/react.js': 20_000,
  'dist/vue.js': 20_000,
  'dist/angular.js': 20_000,
  'dist/svelte.js': 20_000,
  'dist/server.js': 3_000,
};

let failed = false;
for (const [entry, budget] of Object.entries(BUDGET)) {
  const out = await build({
    entryPoints: [entry],
    bundle: true,
    minify: true,
    write: false,
    format: 'esm',
    platform: 'browser',
    treeShaking: true,
    external: ['react', 'vue', '@angular/core', 'rxjs', 'svelte', 'svelte/store'],
    logLevel: 'silent',
  });
  const gz = gzipSync(out.outputFiles[0].contents).length;
  const ok = gz <= budget;
  failed ||= !ok;
  console.log(`${ok ? '✓' : '✗'} ${entry.padEnd(18)} ${String(gz).padStart(6)} B gzip  (budget ${budget})`);
}
process.exit(failed ? 1 : 0);
