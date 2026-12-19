import { defineConfig } from 'tsup';

export default defineConfig({
  entry: {
    index: 'src/index.ts',
    react: 'src/adapters/react/index.ts',
    vue: 'src/adapters/vue/index.ts',
    angular: 'src/adapters/angular/index.ts',
    svelte: 'src/adapters/svelte/index.ts',
    server: 'src/server/index.ts',
  },
  format: ['esm', 'cjs'],
  dts: false,
  clean: true,
  sourcemap: true,
  splitting: true,
  external: ['react', 'vue', '@angular/core', 'rxjs', 'svelte', 'svelte/store'],
});
