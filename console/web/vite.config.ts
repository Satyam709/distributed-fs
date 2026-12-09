import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

export default defineConfig({
  plugins: [react()],
  server: {
    // `npm run dev` proxies the API to a locally running dfs-console.
    proxy: { "/api": "http://localhost:8080" },
  },
  test: {
    environment: "node",
  },
});
