import { test } from "node:test";
import assert from "node:assert/strict";
import { setImmediate as nextTurn } from "node:timers/promises";
import type {
	Kafka,
	ConsumerRunConfig,
	ConsumerConfig,
	ProducerRecord,
	EachMessagePayload,
} from "kafkajs";
import { dlqTopic, topic } from "../src/clients.js";
import { createDlqService } from "../src/dlq-service.js";

const at = { partition: 1, offset: "8" };
const timestamp = "2026-01-01T00:00:00Z";
const body = Buffer.from(
	JSON.stringify({
		id: "550e8400-e29b-41d4-a716-446655440000",
		accountId: "synthetic",
		eventType: "login",
		timestamp,
		duration: 12,
		status: 200,
	}),
);
const key = Buffer.from([0xff, 0]);
function source(offset: string): EachMessagePayload {
	const invalid = offset === "7";
	const id = `${topic}:2:${offset}`;
	const record = {
		id,
		topic,
		partition: 2,
		offset,
		timestamp: "123",
		failedAt: timestamp,
		keyBase64: key.toString("base64"),
		payloadBase64: (invalid ? key : body).toString("base64"),
		...(invalid
			? { category: "malformed_json", details: ["invalid_utf8_or_json"] }
			: {
					category: "retry_exhausted",
					details: ["clickhouse_insert_failed"],
					attempts: 4,
					firstFailedAt: timestamp,
					lastFailedAt: timestamp,
				}),
	};
	return {
		partition: 1,
		message: { key: Buffer.from(id), value: Buffer.from(JSON.stringify(record)), offset },
		pause: () => {},
	} as unknown as EachMessagePayload;
}
const unavailable = async () => {
	throw Error("private diagnostics");
};
function fixture() {
	const closed: string[] = [];
	const sent: ProducerRecord[] = [];
	const groups: string[] = [];
	const client = (name: string) => ({
		connect: async (): Promise<void> => {},
		disconnect: async () => {
			closed.push(name);
		},
	});
	const admin = {
		...client("admin"),
		listTopics: async () => [topic, dlqTopic],
		fetchTopicOffsets: async () => [{ partition: 1, low: "7", high: "9" }],
	};
	const consumer = {
		...client("consumer"),
		events: { CRASH: "crash" },
		on: () => {},
		subscribe: async () => {},
		seek: () => {},
		run: async ({ autoCommit, eachMessage }: ConsumerRunConfig) => {
			assert.equal(autoCommit, false);
			for (const offset of ["7", "8"]) await eachMessage!(source(offset));
		},
	};
	const producer = {
		...client("producer"),
		send: async (record: ProducerRecord) => {
			sent.push(record);
			return [{ partition: 0, baseOffset: "12" }];
		},
	};
	const service = createDlqService({
		admin: () => admin,
		consumer: (config: ConsumerConfig) => {
			groups.push(config.groupId);
			assert.equal(config.allowAutoTopicCreation, false);
			return { ...consumer };
		},
		producer: () => producer,
	} as unknown as Kafka);
	return { service, closed, sent, groups, admin, consumer, producer };
}
test("bounded filtering counts scanned records and concurrent readers only expose requested bytes", async () => {
	const { service, closed, groups, sent } = fixture();
	const [limited, rows, metadata, original] = await Promise.all([
		service.list({ limit: 1, category: "retry_exhausted" }),
		service.list({ category: "retry_exhausted" }),
		service.get(at),
		service.original(at),
	]);
	assert.deepEqual(limited, []);
	assert.deepEqual(rows, [metadata]);
	assert.equal(metadata.dlqOffset, "8");
	assert.equal(metadata.dlqPartition, 1);
	assert.equal("key" in metadata, false);
	assert.equal("payload" in metadata, false);
	assert.deepEqual(original.key, key);
	assert.deepEqual(original.payload, body);
	assert.equal(new Set(groups).size, 4);
	assert.ok(groups.every((group) => group.startsWith("reporting-dlq-inspect-")));
	assert.equal(closed.filter((c) => c === "consumer").length, 4);
	assert.deepEqual(sent, []);
	await assert.rejects(service.get({ ...at, partition: 2 }), /not found/);
	await assert.rejects(service.list({ limit: 0 }), /DLQ operation failed/);
});
test("only explicit confirmation sends one validated record and awaits acknowledgement", async () => {
	const { service, sent, closed } = fixture();
	assert.equal((await service.replay(at, { confirm: false })).status, "dry-run");
	await assert.rejects(
		service.replay({ ...at, offset: "7" }, { confirm: true, corrected: key }),
		/Invalid replay event/,
	);
	await assert.rejects(
		service.replay(at, { confirm: "true" as unknown as boolean }),
		/Explicit replay/,
	);
	assert.deepEqual(sent, []);
	const ack = await service.replay(at, { confirm: true });
	assert.deepEqual(sent, [{ topic, acks: -1, messages: [{ key, value: body }] }]);
	assert.deepEqual(ack, {
		id: `${topic}:2:8`,
		topic,
		partition: 0,
		offset: "12",
		status: "kafka_acknowledged",
		ingestionVerified: false,
	});
	assert.equal(closed.at(-1), "producer");
});
test("admin, consumer and producer errors are sanitized and clients disconnected", async () => {
	const a = fixture();
	a.admin.listTopics = unavailable;
	await assert.rejects(a.service.list(), { message: "DLQ operation failed" });
	assert.deepEqual(a.closed, ["admin"]);
	const b = fixture();
	b.consumer.run = unavailable;
	await assert.rejects(b.service.get(at), { message: "DLQ operation failed" });
	assert.deepEqual(b.closed, ["admin", "consumer"]);
	const c = fixture();
	c.producer.send = unavailable;
	await assert.rejects(c.service.replay(at, { confirm: true }), {
		message: "Kafka publication unconfirmed. Check before retrying.",
	});
	assert.deepEqual(c.closed, ["admin", "consumer", "producer"]);
});
test("a stalled reader times out and disconnects without stopping the caller", async () => {
	const f = fixture();
	f.consumer.run = async () => {};
	await assert.rejects(f.service.list({ timeoutMs: 10 }), /timed out/);
	assert.deepEqual(f.closed, ["admin", "consumer"]);
});
test("cancelling one in-flight reader leaves the other operational", async () => {
	const f = fixture();
	const stop = new AbortController();
	const run = f.consumer.run;
	let first = true;
	f.consumer.run = async (config) => {
		if (first) {
			first = false;
			setImmediate(() => stop.abort(Error("private")));
			return;
		}
		await run(config);
	};
	const aborted = f.service.get(at, { signal: stop.signal });
	const rows = f.service.list();
	await assert.rejects(aborted, { message: "DLQ operation cancelled." });
	assert.equal((await rows).length, 2);
	assert.equal(f.closed.filter((name) => name === "consumer").length, 2);
});
test("late producer connection after cancellation closes again without sending", async () => {
	const f = fixture();
	const stop = new AbortController();
	let finish!: () => void;
	f.producer.connect = () =>
		new Promise<void>((resolve) => {
			finish = resolve;
			setImmediate(() => stop.abort());
		});
	await assert.rejects(f.service.replay(at, { confirm: true, signal: stop.signal }), /cancelled/);
	assert.equal(f.closed.at(-1), "producer");
	finish();
	await nextTurn();
	assert.equal(f.closed.filter((name) => name === "producer").length, 2);
	assert.deepEqual(f.sent, []);
});
