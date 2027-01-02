import { db, kafka, topic, dlqTopic, ensureTopic } from "./clients.js";
import { processBatch } from "./batch.js";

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
	eachBatchAutoResolve: false,
	eachBatch: (payload) =>
		processBatch(
			payload,
			async (values) => {
				try {
					await db.insert({ table: "events", values, format: "JSONEachRow" });
				} catch {
					// KafkaJS logs handler errors. Database diagnostics can contain row data.
					throw new Error("ClickHouse event insertion failed");
				}
			},
			(message) => producer.send({ topic: dlqTopic, acks: -1, messages: [message] }),
		),
});
for (const signal of ["SIGTERM", "SIGINT"])
	process.once(signal, async () => {
		await consumer.disconnect();
		await producer.disconnect();
		await db.close();
		process.exit(0);
	});
