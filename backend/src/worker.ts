import { db, kafka, topic, ensureTopic } from "./clients.js";
import { eventSchema, transform } from "./schema.js";
await ensureTopic();
const consumer = kafka.consumer({ groupId: "reporting-writer-v1", sessionTimeout: 60000 });
await consumer.connect();
await consumer.subscribe({ topic, fromBeginning: true });
await consumer.run({
	eachBatchAutoResolve: false,
	eachBatch: async ({
		batch,
		resolveOffset,
		heartbeat,
		commitOffsetsIfNecessary,
		isRunning,
		isStale,
	}) => {
		for (let i = 0; i < batch.messages.length; i += 1000) {
			if (!isRunning() || isStale()) return;
			const messages = batch.messages.slice(i, i + 1000);
			const values = messages.map((m) =>
				transform(eventSchema.parse(JSON.parse(m.value!.toString()))),
			);
			await db.insert({ table: "events", values, format: "JSONEachRow" });
			if (isStale()) return;
			for (const m of messages) resolveOffset(m.offset);
			await commitOffsetsIfNecessary();
			await heartbeat();
		}
	},
});
for (const signal of ["SIGTERM", "SIGINT"])
	process.once(signal, async () => {
		await consumer.disconnect();
		await db.close();
		process.exit(0);
	});
