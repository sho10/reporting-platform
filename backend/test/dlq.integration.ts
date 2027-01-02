import { test } from "node:test";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { db, kafka, topic, dlqTopic, ensureTopic } from "../src/clients.js";
import { retryClient } from "../src/retry.js";
import { processBatch } from "../src/batch.js";

async function eventually(check: () => Promise<boolean>) {
	for (let i = 0; i < 120; i++) {
		if (await check()) return;
		await delay(250);
	}
	assert.fail("Timed out waiting for integration result");
}

test("existing source, repeated initialization, uncommitted restart, FINAL and retry exhaustion", async (t) => {
	assert.equal(process.env.KAFKA_BROKERS, "kafka:9092");
	assert.equal(process.env.CLICKHOUSE_URL, "http://clickhouse:8123");
	assert.equal(process.env.REDIS_URL, "redis://redis:6379");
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
	let worker = spawn(process.execPath, ["--import", "tsx", "src/worker.ts"], {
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
	let reading = true;
	t.after(async () => {
		if (reading) await reader.disconnect();
	});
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

	// Stop the normal worker and force connection failures on the isolated
	// network without changing the database or stopping ClickHouse.
	await reader.disconnect();
	reading = false;
	async function stopWorker() {
		const exited = once(worker, "exit");
		worker.kill("SIGTERM");
		assert.deepEqual(await exited, [0, null]);
	}
	await stopWorker();
	const redis = retryClient();
	await redis.connect();
	t.after(() => redis.close());
	const startOffline = () =>
		spawn(process.execPath, ["--import", "tsx", "src/worker.ts"], {
			stdio: "inherit",
			env: {
				...process.env,
				CLICKHOUSE_URL: "http://clickhouse:1",
				PROCESSING_MAX_ATTEMPTS: "2",
				PROCESSING_INITIAL_DELAY_MS: "6000",
			},
		});
	const key = `processing-retry:${topic}:0:4`;
	const state = async () => (await redis.store.read([key]))[0];
	const value = JSON.stringify({ ...event, id: "550e8400-e29b-41d4-a716-446655440002" });
	await producer.send({ topic, messages: [{ partition: 0, key: invalid, value }] });
	worker = startOffline();
	await eventually(async () => (await state())?.attempts === 1);
	await stopWorker();
	assert.equal(await offset(), "4");
	const firstFailure = await state();
	assert.equal(firstFailure?.attempts, 1);
	await assert.rejects(redis.store.save([key], null, firstFailure!));
	assert.deepEqual(await state(), firstFailure);
	worker = startOffline();
	await eventually(async () => (await offset()) === "5");
	await eventually(async () => (await state()) === null);
	const exhausted = kafka.consumer({ groupId: "synthetic-exhausted" });
	await exhausted.connect();
	t.after(() => exhausted.disconnect());
	await exhausted.subscribe({ topic: dlqTopic, fromBeginning: true });
	const results: string[] = [];
	await exhausted.run({
		eachMessage: async ({ message }) => {
			if (message.key?.toString() === `${topic}:0:4`) results.push(String(message.value));
		},
	});
	await eventually(async () => results.length > 0);
	const record = JSON.parse(results[0]);
	assert.equal(record.category, "retry_exhausted");
	assert.equal(record.attempts, 2);
	assert.equal(record.firstFailedAt, firstFailure?.firstFailedAt);
	assert.ok(Date.parse(record.lastFailedAt) >= firstFailure!.nextAttemptAt);
	assert.deepEqual(record.details, ["clickhouse_insert_failed"]);
	assert.equal(record.payloadBase64, Buffer.from(value).toString("base64"));
	assert.equal(record.keyBase64, invalid.toString("base64"));
});
