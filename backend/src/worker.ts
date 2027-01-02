import { db, kafka, topic, dlqTopic, ensureTopic } from "./clients.js";
import { processBatch } from "./batch.js";
import { retryClient, retryConfig } from "./retry.js";

const policy = retryConfig();
const redis = retryClient();
const shutdown = new AbortController();
await redis.connect();
await ensureTopic();
const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
await producer.connect();
const consumer = kafka.consumer({ groupId: "reporting-writer-v1", sessionTimeout: 60000 });
// A connected producer can keep a crashed consumer alive. Let Compose restart
// the worker when KafkaJS has decided against an internal restart.
consumer.on(consumer.events.CRASH, ({ payload }) => {
	if (!payload.restart) process.exit(1);
});
await consumer.connect();
await consumer.subscribe({ topic, fromBeginning: true });
await consumer.run({
	autoCommit: false,
	eachBatchAutoResolve: false,
	eachBatch: (payload) =>
		processBatch(
			payload,
			(values) => db.insert({ table: "events", values, format: "JSONEachRow" }),
			(message) => producer.send({ topic: dlqTopic, acks: -1, messages: [message] }),
			{ policy, store: redis.store, signal: shutdown.signal },
		),
});
for (const signal of ["SIGTERM", "SIGINT"])
	process.once(signal, async () => {
		shutdown.abort();
		await consumer.disconnect();
		await redis.close();
		await producer.disconnect();
		await db.close();
		process.exit(0);
	});
