import { defineConfig } from 'vite'
import solid from '@solidjs/vite-plugin'
import tailwindcss from "@tailwindcss/vite"

// https://vitejs.dev/config/
export default defineConfig({
    plugins: [solid(), tailwindcss()],
    // ui-sdk warns when its core entries are pre-bundled separately from the
    // copies the Solid adapter loads.
    optimizeDeps: { exclude: ["@ui-sdk/core"] },
    build: {
        rollupOptions: {
            output: {
                entryFileNames: 'assets/[name].js',
                chunkFileNames: 'assets/[name].js',
                assetFileNames: 'assets/[name].[ext]',
            }
        }
    }
})
