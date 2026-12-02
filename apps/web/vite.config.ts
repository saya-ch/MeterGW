import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    port: 5173,
    proxy: {
      '/admin': 'http://127.0.0.1:3800',
      '/v1': 'http://127.0.0.1:3800',
      '/health': 'http://127.0.0.1:3800',
      '/metrics': 'http://127.0.0.1:3800',
    },
  },
})
