import { defineConfig } from 'tsup';

// The SharedWorker script: one self-contained classic script (no imports), so
// `new SharedWorker(url)` works without `{ type: 'module' }` in every browser.
export default defineConfig({
  entry: { worker: 'src/worker/entry.ts' },
  format: ['iife'],
  platform: 'browser',
  target: 'es2020',
  minify: true,
  clean: false,
  dts: false,
  sourcemap: false,
  splitting: false,
});
