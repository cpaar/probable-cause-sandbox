# order-events-pipeline

A small data pipeline: a producer writes order events to Kafka, a consumer
validates and enriches them and stores them in PostgreSQL.

- `src/producer.ts` writes about 20 orders per second to three partitions.
- `src/consumer.ts` processes each partition in order and stores the orders.
- The consumer also reports the order value per region every two seconds.
- Both expose Prometheus metrics on port 9100 and log JSON to stdout.

This repository is the demo target of `probable-cause`, which starts it with
Docker Compose and files its triage issues here.
