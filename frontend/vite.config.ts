import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// Vite 配置：开发服务器代理后端接口，构建产物输出到 dist/（由 go:embed 打进二进制）。
export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "/v1": { target: "http://127.0.0.1:8848", changeOrigin: true },
      "/metrics": { target: "http://127.0.0.1:8848", changeOrigin: true },
      "/healthz": { target: "http://127.0.0.1:8848", changeOrigin: true },
    },
  },
});
