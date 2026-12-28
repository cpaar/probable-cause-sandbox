import { randomInt, randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import kafkaJs from "@confluentinc/kafka-javascript";
import { Counter } from "@prometheus-io/client";
import type { Order } from "./order.ts";
import { commit, log, required, serveOps } from "./runtime.ts";

const { Kafka } = kafkaJs.KafkaJS;
const topic = required("KAFKA_TOPIC");
const settings = { messagesPerSecond: 20 };

const produced = new Counter({
  name: "orders_produced_total",
  help: "Orders written to Kafka.",
});

const kafka = new Kafka({ kafkaJS: { brokers: [required("KAFKA_BROKER")] } });
const admin = kafka.admin();
await admin.connect();
await admin.createTopics({ topics: [{ topic, numPartitions: 3 }] });
await admin.disconnect();

const producer = kafka.producer();
await producer.connect();
serveOps(settings);
log("info", "producer started", { topic, commit, messagesPerSecond: settings.messagesPerSecond });

let running = true;
process.once("SIGTERM", () => (running = false));

let sinceSummary = 0;
let lastSummary = Date.now();
while (running) {
  const batch = Math.max(0, Math.round(settings.messagesPerSecond / 4));
  if (batch > 0) {
    const messages = Array.from({ length: batch }, () => {
      const order: Order = {
        orderId: randomUUID(),
        customerId: `c-${randomInt(500)}`,
        amountCents: randomInt(500, 20_000),
        currency: "EUR",
        createdAt: new Date().toISOString(),
      };
      return { key: order.customerId, value: JSON.stringify(order) };
    });
    await producer.send({ topic, messages });
    produced.inc(batch);
    sinceSummary += batch;
  }
  if (Date.now() - lastSummary >= 15_000) {
    log("info", "orders produced", { count: sinceSummary, seconds: 15 });
    sinceSummary = 0;
    lastSummary = Date.now();
  }
  await sleep(250);
}
await producer.disconnect();
