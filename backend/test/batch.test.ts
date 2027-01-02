import { test } from "node:test";
import assert from "node:assert/strict";
import type { EachBatchPayload, Message } from "kafkajs";
import { processBatch } from "../src/batch.js";

const event = {
	id: "550e8400-e29b-41d4-a716-446655440000",
	accountId: "synthetic",
	eventType: "update",
	duration: 1,
	status: 200,
	timestamp: "2026-01-01T00:00:00Z",
};
const encode = (value: unknown) => Buffer.from(JSON.stringify(value));
const valid = encode(event);
const bad = Buffer.from([255, 0, 128]);
function fixture(...values: (Buffer | null)[]) {
	const resolved: string[] = [];
	const sent: Message[] = [];
	const calls: string[] = [];
	const payload = {
		batch: {
			topic: "test",
			partition: 2,
			messages: values.map((value, index) => ({
				value,
				key: bad,
				timestamp: "123",
				offset: String(index),
			})),
		},
		isRunning: () => true,
		isStale: () => false,
		resolveOffset: (offset: string) => resolved.push(offset),
		heartbeat: async () => {},
		commitOffsetsIfNecessary: async () => {
			calls.push("commit");
		},
	} as unknown as EachBatchPayload;
	const publish = async (message: Message) => {
		sent.push(message);
		calls.push("publish");
	};
	const insert = async (rows: { status: number }[]) => {
		calls.push("insert " + rows.map((row) => row.status).join(","));
	};
	return {
		payload,
		resolved,
		sent,
		calls,
		publish,
		insert,
		run: () => processBatch(payload, insert, publish),
	};
}
test("valid rows on both sides of a failure are inserted together before commit", async () => {
	const f = fixture(valid, bad, encode({ ...event, status: 404 }));
	await f.run();
	assert.deepEqual(f.calls, ["publish", "insert 200,404", "commit"]);
	assert.deepEqual(f.resolved, ["0", "1", "2"]);
});
test("invalid-only chunk preserves binary, null and empty values with safe metadata", async () => {
	const f = fixture(
		bad,
		null,
		Buffer.alloc(0),
		Buffer.from("{"),
		encode({ secret: "sensitive" }),
		encode({ ...event, status: "200" }),
		encode({ ...event, duration: -1 }),
	);
	await f.run();
	const records = f.sent.map((m) => JSON.parse(String(m.value)));
	assert.deepEqual(
		records.map((r) => r.category),
		[
			"malformed_json",
			"empty_value",
			"empty_value",
			"malformed_json",
			"invalid_event",
			"invalid_event",
			"invalid_event",
		],
	);
	assert.equal(records[1].payloadBase64, null);
	assert.equal(records[2].payloadBase64, "");
	assert.equal(f.sent[0].key, "test:2:0");
	assert.ok(Number.isFinite(Date.parse(records[0].failedAt)));
	assert.deepEqual(records[0], {
		id: "test:2:0",
		topic: "test",
		partition: 2,
		offset: "0",
		timestamp: "123",
		keyBase64: bad.toString("base64"),
		payloadBase64: bad.toString("base64"),
		category: "malformed_json",
		details: ["invalid_utf8_or_json"],
		failedAt: records[0].failedAt,
	});
	assert.ok(records[4].details.includes("id.invalid_type"));
	assert.doesNotMatch(JSON.stringify(records[4].details), /secret|sensitive/);
	assert.equal(f.resolved.length, 7);
	assert.deepEqual(f.calls, [...Array(7).fill("publish"), "commit"]);
});
test("failed publish leaves the entire mixed chunk unresolved", async () => {
	const f = fixture(valid, bad, valid);
	await assert.rejects(
		processBatch(f.payload, f.insert, async () => {
			throw Error("offline");
		}),
		/offline/,
	);
	assert.deepEqual(f.resolved, []);
	assert.deepEqual(f.calls, []);
});
test("ClickHouse timeout never quarantines valid data", async () => {
	const f = fixture(valid);
	await assert.rejects(
		processBatch(
			f.payload,
			async () => {
				throw Error("timeout");
			},
			f.publish,
		),
		/timeout/,
	);
	assert.deepEqual(f.calls, []);
	assert.deepEqual(f.resolved, []);
});
test("restart after acknowledgement repeats the same DLQ key", async () => {
	const f = fixture(bad, valid);
	await assert.rejects(
		processBatch(
			f.payload,
			async () => {
				throw Error("offline");
			},
			f.publish,
		),
	);
	assert.deepEqual(f.resolved, []);
	const restarted = fixture(bad, valid);
	await restarted.run();
	assert.equal(restarted.sent[0].key, f.sent[0].key);
	assert.deepEqual(restarted.resolved, ["0", "1"]);
});
test("stale batch stops after heartbeat", async () => {
	const f = fixture(bad, valid);
	let stale = false;
	f.payload.isStale = () => stale;
	f.payload.heartbeat = async () => {
		stale = true;
	};
	await f.run();
	assert.deepEqual(f.calls, ["publish"]);
	assert.deepEqual(f.resolved, []);
});
test("oversized input stops at last complete chunk", async () => {
	const f = fixture(...Array(1000).fill(valid), valid, Buffer.alloc(1500001));
	await assert.rejects(f.run(), /size/);
	assert.equal(f.resolved.length, 1000);
	assert.equal(f.resolved.at(-1), "999");
	assert.equal(f.sent.length, 0);
});
