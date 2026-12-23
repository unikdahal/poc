import { brotliCompressSync, constants, gzipSync } from "node:zlib";
import { defineConfig, type Plugin } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

/**
 * Writes `.br` and `.gz` next to every text asset. The server embeds them, so
 * nothing is compressed per request. Also drops the WOFF 1 copy of each font:
 * every browser that can run the UI reads WOFF2.
 */
function pack(): Plugin {
  return {
    name: "ember-pack",
    apply: "build",
    enforce: "post",
    generateBundle(_, bundle) {
      for (const [name, item] of Object.entries(bundle)) {
        if (name.endsWith(".woff")) {
          delete bundle[name];
          continue;
        }
        if (item.type === "asset" && name.endsWith(".css")) {
          item.source = String(item.source).replace(/,\s*url\([^)]*\.woff\)\s*format\(["']?woff["']?\)/g, "");
        }
      }
    },
    writeBundle: {
      order: "post",
      async handler(options, bundle) {
        const { readFile, writeFile } = await import("node:fs/promises");
        for (const name of Object.keys(bundle)) {
          if (!/^assets\/.*\.(js|css|svg)$/.test(name)) continue;
          const file = `${options.dir}/${name}`;
          const raw = await readFile(file);
          if (raw.length < 1024) continue;
          await writeFile(`${file}.br`, brotliCompressSync(raw, { params: { [constants.BROTLI_PARAM_QUALITY]: 11, [constants.BROTLI_PARAM_SIZE_HINT]: raw.length } }));
          await writeFile(`${file}.gz`, gzipSync(raw, { level: 9 }));
        }
      },
    },
  };
}

// `npm run dev` proxies the API to a running ember on :18080
export default defineConfig({
  plugins: [react(), tailwindcss(), pack()],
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
