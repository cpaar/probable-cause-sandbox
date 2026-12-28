import { setTimeout as sleep } from "node:timers/promises";
import kafkaJs from "@confluentinc/kafka-javascript";
import pg from "pg";
import { Counter, Gauge, Histogram } from "@prometheus-io/client";
import { parseOrder, type Order } from "./order.ts";
import { commit, log, required, serveOps } from "./runtime.ts";

const { Kafka } = kafkaJs.KafkaJS;
const topic = required("KAFKA_TOPIC");
/** Time the region lookup takes per order, and time a report takes to render. */
const settings = { enrichMs: 2, reportMs: 5 };

const stage = new Histogram({
  name: "order_stage_duration_seconds",
  help: "Time spent per order in each processing stage.",
  labelNames: ["stage"],
  buckets: [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
});
const processed = new Counter({
  name: "orders_processed_total",
  help: "Orders stored in PostgreSQL.",
  labelNames: ["partition"],
});
const failed = new Counter({
  name: "orders_failed_total",
  help: "Attempts to process an order that failed.",
  labelNames: ["partition", "stage"],
});
const newest = new Gauge({
  name: "orders_newest_stored_timestamp_seconds",
  help: "Creation time of the newest order stored in PostgreSQL.",
});

const totals = new Gauge({
  name: "orders_amount_euros",
  help: "Value of all stored orders by region.",
  labelNames: ["region"],
});

const pool = new pg.Pool({
  connectionString: required("DATABASE_URL"),
  max: 5,
  connectionTimeoutMillis: 5_000,
});
new Gauge({
  name: "db_pool_connections",
  help: "Connections in the PostgreSQL pool by state.",
  labelNames: ["state"],
  collect() {
    this.set({ state: "in_use" }, pool.totalCount - pool.idleCount);
    this.set({ state: "idle" }, pool.idleCount);
    this.set({ state: "waiting" }, pool.waitingCount);
  },
});
new Gauge({ name: "db_pool_max_connections", help: "Configured pool size." }).set(5);

async function enrich(order: Order): Promise<Order & { region: string }> {
  await sleep(settings.enrichMs);
  return { ...order, region: Number(order.customerId.slice(2)) % 2 === 0 ? "north" : "south" };
}

async function store(order: Order & { region: string }): Promise<void> {
  await pool.query(
    `INSERT INTO orders (order_id, customer_id, amount_cents, currency, region, created_at)
     VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (order_id) DO NOTHING`,
    [order.orderId, order.customerId, order.amountCents, order.currency, order.region, order.createdAt],
  );
}

const window = { count: 0, enrichMs: 0, storeMs: 0 };

async function timed<T>(name: "enrich" | "store", work: () => Promise<T>): Promise<T> {
  const start = performance.now();
  try {
    return await work();
  } finally {
    const ms = performance.now() - start;
    stage.observe({ stage: name }, ms / 1000);
    window[`${name}Ms`] += ms;
  }
}

const kafka = new Kafka({ kafkaJS: { brokers: [required("KAFKA_BROKER")] } });
const consumer = kafka.consumer({
  kafkaJS: { groupId: "order-writer", fromBeginning: true, autoCommit: true, autoCommitInterval: 1_000 },
});
await consumer.connect();
await consumer.subscribe({ topic });
serveOps(settings);
log("info", "consumer started", { topic, commit, group: "order-writer" });

await consumer.run({
  eachMessage: async ({ partition, message }) => {
    let at = "parse";
    try {
      const order = parseOrder(message.value?.toString() ?? "");
      at = "enrich";
      const enriched = await timed("enrich", () => enrich(order));
      at = "store";
      await timed("store", () => store(enriched));
      processed.inc({ partition });
      newest.set(Date.parse(order.createdAt) / 1000);
      window.count += 1;
    } catch (err) {
      failed.inc({ partition, stage: at });
      log("error", "order failed", {
        partition,
        offset: message.offset,
        stage: at,
        error: err instanceof Error ? err.message : String(err),
      });
      throw err; // the client retries the same offset, so order within a partition is kept
    }
  },
});

setInterval(() => {
  const { count, enrichMs, storeMs } = window;
  log("info", "orders stored", {
    count,
    seconds: 15,
    avgEnrichMs: count ? Math.round(enrichMs / count) : null,
    avgStoreMs: count ? Math.round(storeMs / count) : null,
  });
  Object.assign(window, { count: 0, enrichMs: 0, storeMs: 0 });
}, 15_000);

/** Totals per region. Reads all pages of the report on one connection, so they are consistent. */
async function report(): Promise<void> {
  const db = await pool.connect();
  try {
    const { rows } = await db.query("SELECT region, count(*) AS orders, sum(amount_cents) AS cents FROM orders GROUP BY region");
    await sleep(settings.reportMs);
    totals.reset();
    for (const row of rows) totals.set({ region: row.region }, Number(row.cents) / 100);
  } finally {
    db.release();
  }
}
setInterval(() => {
  report().catch((err: unknown) =>
    log("error", "report failed", { error: err instanceof Error ? err.message : String(err) }));
}, 2_000);

process.once("SIGTERM", async () => {
  await consumer.disconnect();
  await pool.end();
  process.exit(0);
});
