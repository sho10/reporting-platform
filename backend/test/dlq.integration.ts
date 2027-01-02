import { test } from "node:test";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { db, kafka, topic, dlqTopic, ensureTopic } from "../src/clients.js";
import { processBatch } from "../src/batch.js";

async function eventually(check: () => Promise<boolean>) {
	for (let i = 0; i < 120; i++) {
		if (await check()) return;
		await delay(250);
	}
	assert.fail("Timed out waiting for integration result");
}

test("existing source, repeated initialization, uncommitted restart and FINAL", async (t) => {
	assert.equal(process.env.KAFKA_BROKERS, "kafka:9092");
	assert.equal(process.env.CLICKHOUSE_URL, "http://clickhouse:8123");
	const admin = kafka.admin();
	await admin.connect();
	t.after(async () => {
		await admin.disconnect();
		await db.close();
	});
	assert.ok(
		!(await admin.listTopics()).some((name) => [topic, dlqTopic].includes(name)),
		"Requires fresh Compose volumes",
	);
	await admin.createTopics({ topics: [{ topic, numPartitions: 3, replicationFactor: 1 }] });
	await ensureTopic();
	await ensureTopic();
	const metadata = await admin.fetchTopicMetadata({ topics: [topic, dlqTopic] });
	assert.deepEqual(
		metadata.topics.map((t) => t.partitions.length),
		[3, 3],
	);
	const producer = kafka.producer();
	await producer.connect();
	t.after(() => producer.disconnect());
	const groupId = "reporting-writer-v1";
	const offset = async () =>
		(await admin.fetchOffsets({ groupId, topics: [topic] }))[0].partitions.find(
			(p) => p.partition === 0,
		)?.offset;
	const event = {
		id: "550e8400-e29b-41d4-a716-446655440000",
		accountId: "synthetic",
		eventType: "login",
		timestamp: new Date().toISOString(),
		duration: 10,
		status: 200,
	};
	const invalid = Buffer.from([0xff, 0x80]);
	await producer.send({
		topic,
		messages: [
			JSON.stringify(event),
			invalid,
			JSON.stringify({ ...event, id: "550e8400-e29b-41d4-a716-446655440001" }),
			JSON.stringify(event),
		].map((value) => ({ partition: 0, key: null, value })),
	});
	// Simulate shutdown after Kafka acknowledges the DLQ write, before insertion.
	const first = kafka.consumer({ groupId });
	await first.connect();
	let acknowledged = false;
	try {
		await first.subscribe({ topic, fromBeginning: true });
		await first.run({
			eachBatchAutoResolve: false,
			eachBatch: (payload) =>
				processBatch(
					{ ...payload, isRunning: () => !acknowledged },
					async () => assert.fail("unexpected insert"),
					async (message) => {
						await producer.send({ topic: dlqTopic, acks: -1, messages: [message] });
						acknowledged = true;
					},
				),
		});
		await eventually(async () => acknowledged);
	} finally {
		await first.disconnect();
	}
	assert.ok(["-1", "0"].includes(String(await offset())));
	const worker = spawn(process.execPath, ["--import", "tsx", "src/worker.ts"], {
		stdio: "inherit",
	});
	t.after(async () => {
		if (worker.exitCode === null && !worker.signalCode) {
			const exited = once(worker, "exit");
			worker.kill("SIGTERM");
			await exited;
		}
	});
	await eventually(async () => (await offset()) === "4");
	const result = await db.query({
		query: "SELECT id FROM events FINAL ORDER BY id",
		format: "JSONEachRow",
	});
	assert.deepEqual(await result.json(), [
		{ id: event.id },
		{ id: "550e8400-e29b-41d4-a716-446655440001" },
	]);
	const reader = kafka.consumer({ groupId: "synthetic-reader" });
	await reader.connect();
	t.after(() => reader.disconnect());
	await reader.subscribe({ topic: dlqTopic, fromBeginning: true });
	const records: string[] = [];
	await reader.run({
		eachMessage: async ({ message }) => {
			const record = JSON.parse(String(message.value));
			assert.equal(record.keyBase64, null);
			assert.equal(record.payloadBase64, invalid.toString("base64"));
			assert.equal(record.id, message.key?.toString());
			records.push(record.id);
		},
	});
	await eventually(async () => records.length >= 2);
	assert.deepEqual(records, [`${topic}:0:1`, `${topic}:0:1`]);
});
