import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

// `npm run dev` proxies the API to a running ember on :18080
export default defineConfig({
  plugins: [react(), tailwindcss()],
  build: { outDir: "dist", assetsDir: "assets", chunkSizeWarningLimit: 2000 },
  server: {
    proxy: {
      "/api": "http://127.0.0.1:18080",
      "/v2": "http://127.0.0.1:18080",
      "/classic": "http://127.0.0.1:18080",
      "/static": "http://127.0.0.1:18080",
    },
  },
});
