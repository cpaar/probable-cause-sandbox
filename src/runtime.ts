import { createServer } from "node:http";
import { collectDefaultMetrics, Gauge, register } from "@prometheus-io/client";

/** The commit the running image was built from. */
export const commit = process.env.COMMIT ?? "dev";

type Level = "info" | "warn" | "error";

export function log(level: Level, msg: string, fields: Record<string, unknown> = {}): void {
  console.log(JSON.stringify({ ts: new Date().toISOString(), level, msg, ...fields }));
}

/**
 * Serves /metrics, and /settings so tunables can change without a restart.
 * The port is only reachable inside the Compose network.
 */
export function serveOps(settings: Record<string, number>, port = 9100): void {
  collectDefaultMetrics();
  new Gauge({ name: "app_build_info", help: "The commit this service was built from.", labelNames: ["commit"] })
    .set({ commit }, 1);
  createServer(async (req, res) => {
    if (req.url === "/metrics") {
      res.setHeader("content-type", register.contentType);
      res.end(await register.metrics());
      return;
    }
    if (req.url === "/settings" && req.method === "PUT") {
      let body = "";
      for await (const chunk of req) body += chunk;
      for (const [key, value] of Object.entries(JSON.parse(body) as Record<string, unknown>)) {
        if (key in settings && typeof value === "number") settings[key] = value;
      }
    }
    res.setHeader("content-type", "application/json");
    res.end(JSON.stringify(settings));
  }).listen(port);
}

export function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is not set`);
  return value;
}
