import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// The dev server forwards API calls to FastAPI on port 8000,
// so the dashboard can use relative URLs like /alerts.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/alerts": "http://127.0.0.1:8000",
      "/attacker_profiles": "http://127.0.0.1:8000",
    },
  },
});
