import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

export default defineConfig({
  plugins: [vue()],
  build: {
    outDir: 'assets',
    emptyOutDir: false,
    reportCompressedSize: false,
    lib: { entry: 'src/main.ts', formats: ['es'], fileName: () => 'console.js' },
  },
  define: { 'process.env.NODE_ENV': JSON.stringify('production') },
})
