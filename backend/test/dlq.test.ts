import { test } from "node:test";
import assert from "node:assert/strict";
import { options } from "../src/dlq-cli.js";
import { displayBytes, parseRecord, replay } from "../src/dlq.js";
import { topic } from "../src/clients.js";

const event = {
	id: "550e8400-e29b-41d4-a716-446655440000",
	accountId: "synthetic",
	eventType: "login",
	timestamp: "2026-01-01T08:00:00+08:00",
	duration: 10,
	status: 200,
};
const value = Buffer.from(JSON.stringify(event, null, 2));
const binary = Buffer.from([255, 0, 128]);
const base = {
	id: `${topic}:1:7`,
	topic,
	partition: 1,
	offset: "7",
	timestamp: "123",
	keyBase64: binary.toString("base64"),
	payloadBase64: binary.toString("base64"),
	failedAt: event.timestamp.replace("08:00:00+08:00", "00:00:00Z"),
	category: "malformed_json",
	details: ["invalid_utf8_or_json"],
};
const exhausted = {
	...base,
	payloadBase64: value.toString("base64"),
	category: "retry_exhausted",
	details: ["clickhouse_insert_failed"],
	attempts: 4,
	firstFailedAt: base.failedAt,
	lastFailedAt: base.failedAt,
};
function letter(record: object) {
	return parseRecord({ key: Buffer.from(base.id), value: Buffer.from(JSON.stringify(record)) });
}
test("requires exactly one explicit selection and one replay mode", () => {
	const args = ["replay", "--partition", "1", "--offset", "9007199254740993"];
	assert.equal(options([...args, "--dry-run"]).selection?.offset, args[4]);
	for (const invalid of [
		args,
		["replay", "--confirm"],
		[...args, "--confirm", "--dry-run"],
		[...args, "--confirm", "--offset", "2"],
		["list", "--confirm"],
		["list", "--limit", "1001"],
		["list", "--timeout-ms", "0"],
		["list", "--category", "anything"],
		["show", "--offset", "2"],
	])
		assert.throws(() => options(invalid));
});
test("binary keys and payloads are separate from validated metadata", () => {
	const record = letter(base);
	assert.deepEqual(record.key, binary);
	assert.deepEqual(record.payload, binary);
	assert.equal("payloadBase64" in record.metadata, false);
	assert.deepEqual(displayBytes(binary), { base64: base.payloadBase64, utf8: null });
	assert.deepEqual(displayBytes(Buffer.from("{")), { base64: "ew==", utf8: "{" });
	assert.equal(displayBytes(null), null);
	assert.equal(
		letter({ ...base, category: "empty_value", details: ["null"], payloadBase64: null })
			.payload,
		null,
	);
	assert.deepEqual(
		letter({ ...base, category: "empty_value", details: ["empty"], payloadBase64: "" }).payload,
		Buffer.alloc(0),
	);
});
test("malformed envelopes fail closed without leaking diagnostics", () => {
	for (const patch of [
		{ id: "bad" },
		{ topic: "other" },
		{ offset: "-1" },
		{ keyBase64: "AB==" },
		{ payloadBase64: "not-base64!" },
		{ details: ["secret"] },
		{ category: "retry_exhausted" },
		{ failedAt: "secret" },
		{ category: "unknown" },
	])
		assert.throws(() => letter({ ...base, ...patch }), { message: "Invalid DLQ envelope" });
	for (const bad of [binary, Buffer.from("{"), null])
		assert.throws(() => parseRecord({ key: null, value: bad }), /Invalid DLQ envelope/);
});
test("dry run validates without publication, confirmation preserves original bytes", async () => {
	let calls = 0;
	const send = async (key: Buffer | null, body: Buffer) => {
		calls++;
		assert.deepEqual(key, binary);
		assert.deepEqual(body, value);
		assert.deepEqual(JSON.parse(body.toString()), event);
		return { partition: 2, offset: "81" };
	};
	assert.equal((await replay(letter(exhausted), undefined, false, send)).status, "dry-run");
	assert.equal(calls, 0);
	assert.equal(
		(await replay(letter(exhausted), undefined, true, send)).status,
		"kafka_acknowledged",
	);
	assert.equal(calls, 1);
});
test("invalid originals and corrections never publish", async () => {
	let calls = 0;
	const send = async () => {
		calls++;
		return { partition: 0, offset: "1" };
	};
	for (const bad of [binary, Buffer.from("{"), Buffer.from("{}"), Buffer.from("[]")]) {
		await assert.rejects(
			replay(
				letter({ ...exhausted, payloadBase64: bad.toString("base64") }),
				undefined,
				true,
				send,
			),
			/Invalid replay event/,
		);
		await assert.rejects(replay(letter(base), bad, true, send), /Invalid replay event/);
	}
	await assert.rejects(replay(letter(base), undefined, true, send), /stdin/);
	await assert.rejects(replay(letter(exhausted), value, true, send), /stdin/);
	assert.equal(calls, 0);
});
test("corrected payloads use account key and publication errors stay sanitized", async () => {
	await replay(letter(base), value, true, async (key, body) => {
		assert.equal(key?.toString(), event.accountId);
		assert.deepEqual(JSON.parse(body.toString()), event);
		return { partition: 1, offset: "8" };
	});
	await assert.rejects(
		replay(letter(base), value, true, async () => {
			throw Error("secret");
		}),
		{ message: "Kafka publication unconfirmed. Check before retrying." },
	);
});
