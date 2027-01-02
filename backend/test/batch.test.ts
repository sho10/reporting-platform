import { test } from "node:test";
import assert from "node:assert/strict";
import type { EachBatchPayload, Message } from "kafkajs";
import { retryConfig, backoff, type Retries, type Failure } from "../src/retry.js";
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

function retries() {
	let time = 100000;
	const controller = new AbortController();
	const data = new Map<string, Failure>();
	const waits: number[] = [];
	const options: Retries = {
		policy: retryConfig({ PROCESSING_INITIAL_DELAY_MS: "10" }),
		signal: controller.signal,
		now: () => time,
		random: () => 1,
		sleep: async (ms) => {
			time += ms;
			waits.push(ms);
		},
		store: {
			read: async (keys) => keys.map((key) => data.get(key) ?? null),
			save: async (keys, previous, next) => {
				for (const key of keys) {
					assert.deepEqual(data.get(key) ?? null, previous);
					data.set(key, next);
				}
			},
			clear: async (keys) => {
				for (const key of keys) data.delete(key);
			},
		},
	};
	return { options, data, waits, controller };
}
test("bounded exponential jitter and startup validation", () => {
	const p = retryConfig({});
	assert.deepEqual(p, { attempts: 4, initial: 1000, maximum: 30000 });
	assert.deepEqual(
		[1, 2, 3, 6, 50].map((n) => backoff(p, n, () => 1)),
		[1000, 2000, 4000, 30000, 30000],
	);
	assert.equal(
		backoff(p, 1, () => 0),
		800,
	);
	for (const value of ["", "0", "-1", "1.5", "NaN", "101"])
		assert.throws(() => retryConfig({ PROCESSING_MAX_ATTEMPTS: value }));
	assert.throws(() => retryConfig({ PROCESSING_MAX_DELAY_MS: "999" }));
});
for (const failures of [0, 1, 2, 3])
	test(`success after ${failures} failures`, async () => {
		const f = fixture(valid);
		const r = retries();
		let calls = 0;
		await processBatch(
			f.payload,
			async () => {
				assert.deepEqual(f.resolved, []);
				if (calls++ < failures) throw Error("synthetic");
			},
			f.publish,
			r.options,
		);
		assert.equal(calls, failures + 1);
		assert.deepEqual(r.waits, [10, 20, 40].slice(0, failures));
		assert.deepEqual(f.calls, ["commit"]);
		assert.equal(r.data.size, 0);
	});
test("validation bypasses retry store and fresh valid rows stay batched", async () => {
	const f = fixture(valid, bad, valid);
	const r = retries();
	const read = r.options.store.read;
	r.options.store.read = async (keys) => {
		assert.deepEqual(keys, ["processing-retry:test:2:0", "processing-retry:test:2:2"]);
		return read(keys);
	};
	await processBatch(f.payload, f.insert, f.publish, r.options);
	assert.deepEqual(f.calls, ["publish", "insert 200,200", "commit"]);
	assert.equal(JSON.parse(String(f.sent[0].value)).attempts, undefined);
	assert.deepEqual(r.waits, []);
});
test("failed batch isolates one row with exact metadata and safe details", async () => {
	const poison = encode({ ...event, status: 500 });
	const f = fixture(valid, poison, valid);
	const r = retries();
	const groups: number[][] = [];
	await processBatch(
		f.payload,
		async (rows) => {
			groups.push(rows.map((row) => row.status));
			if (rows.some((row) => row.status === 500)) throw Error("secret SQL");
		},
		f.publish,
		r.options,
	);
	assert.deepEqual(groups, [[200, 500, 200], [200], [500], [500], [500], [200]]);
	assert.deepEqual(f.calls, ["publish", "commit"]);
	assert.deepEqual(f.resolved, ["0", "1", "2"]);
	const record = JSON.parse(String(f.sent[0].value));
	assert.deepEqual(record, {
		id: "test:2:1",
		topic: "test",
		partition: 2,
		offset: "1",
		timestamp: "123",
		keyBase64: bad.toString("base64"),
		payloadBase64: poison.toString("base64"),
		category: "retry_exhausted",
		attempts: 4,
		firstFailedAt: new Date(100000).toISOString(),
		lastFailedAt: new Date(100070).toISOString(),
		failedAt: record.failedAt,
		details: ["clickhouse_insert_failed"],
	});
	assert.equal(r.data.size, 0);
});
const fail = async () => {
	throw Error("unavailable");
};
test("exhausted state survives publication and commit errors until confirmed commit", async () => {
	const r = retries();
	const f = fixture(valid);
	await assert.rejects(processBatch(f.payload, fail, fail, r.options));
	assert.deepEqual(f.resolved, []);
	assert.equal([...r.data.values()][0].attempts, 4);
	f.payload.commitOffsetsIfNecessary = fail;
	await assert.rejects(processBatch(f.payload, f.insert, f.publish, r.options));
	assert.deepEqual(f.calls, ["publish"]);
	assert.equal(r.data.size, 1);
	const restarted = fixture(valid);
	restarted.payload.commitOffsetsIfNecessary = async (offsets) => {
		assert.equal(r.data.size, 1);
		assert.deepEqual(offsets, {
			topics: [{ topic: "test", partitions: [{ partition: 2, offset: "1" }] }],
		});
	};
	await processBatch(restarted.payload, restarted.insert, restarted.publish, r.options);
	assert.deepEqual(restarted.calls, ["publish"]);
	assert.equal(r.data.size, 0);
});
for (const operation of ["read", "save"] as const)
	test("Redis failure on " + operation + " stops progress", async () => {
		const r = retries();
		r.options.store[operation] = fail;
		const f = fixture(valid);
		await assert.rejects(processBatch(f.payload, fail, f.publish, r.options), /unavailable/);
		assert.deepEqual(f.resolved, []);
		assert.deepEqual(f.calls, []);
	});
for (const stop of ["shutdown", "rebalance"])
	test(stop + " interrupts backoff and restart resumes count", async () => {
		const f = fixture(valid);
		const r = retries();
		let stale = false,
			beats = 0;
		f.payload.isStale = () => stale;
		f.payload.heartbeat = async () => {
			beats++;
		};
		r.options.sleep = async () => {
			if (stop === "shutdown") r.controller.abort();
			else stale = true;
		};
		await processBatch(f.payload, fail, f.publish, r.options);
		assert.ok(beats > 0);
		assert.deepEqual(f.resolved, []);
		assert.deepEqual(f.calls, []);
		const restarted = fixture(valid);
		const next = retries();
		await processBatch(restarted.payload, fail, restarted.publish, {
			...next.options,
			store: r.options.store,
		});
		assert.deepEqual(next.waits, [10, 20, 40]);
		assert.equal(JSON.parse(String(restarted.sent[0].value)).attempts, 4);
		assert.equal(r.data.size, 0);
	});

test("a failed cleanup leaves the committed budget intact", async () => {
	const f = fixture(valid);
	const r = retries();
	r.options.store.clear = fail;
	let attempts = 0;
	await assert.rejects(
		processBatch(
			f.payload,
			async () => {
				if (!attempts++) throw Error("timeout");
			},
			f.publish,
			r.options,
		),
		/unavailable/,
	);
	assert.deepEqual(f.calls, ["commit"]);
	assert.equal(r.data.size, 1);
});
test("long waits heartbeat between timer slices", async () => {
	const f = fixture(valid);
	const r = retries();
	r.options.policy.initial = 1200;
	let beats = 0;
	f.payload.heartbeat = async () => {
		beats++;
	};
	let attempts = 0;
	await processBatch(
		f.payload,
		async () => {
			if (!attempts++) throw Error("offline");
		},
		f.publish,
		r.options,
	);
	assert.deepEqual(r.waits, [500, 500, 200]);
	assert.ok(beats >= 4);
});
