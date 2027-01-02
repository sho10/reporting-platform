import type { EachBatchPayload, KafkaMessage, Message } from "kafkajs";
import { eventSchema, transform } from "./schema.js";

type Row = ReturnType<typeof transform>;
type Source = { topic: string; partition: number };
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

function classify(message: KafkaMessage, source: Source): { row: Row } | { dead: Message } {
	const { key, value, offset, timestamp } = message;
	function reject(category: string, details: string[]) {
		// Allow for Base64 expansion and leave room for the Kafka record envelope.
		if ((key?.length ?? 0) + (value?.length ?? 0) > 1500000)
			throw new Error("DLQ record exceeds supported size");
		const id = `${source.topic}:${source.partition}:${offset}`;
		const record = {
			id,
			...source,
			offset,
			timestamp,
			keyBase64: key?.toString("base64") ?? null,
			payloadBase64: value?.toString("base64") ?? null,
			category,
			details,
			failedAt: new Date().toISOString(),
		};
		return { dead: { key: id, value: JSON.stringify(record) } };
	}
	if (!value?.length) return reject("empty_value", [value === null ? "null" : "empty"]);
	let input: unknown;
	try {
		input = JSON.parse(decoder.decode(value));
	} catch {
		return reject("malformed_json", ["invalid_utf8_or_json"]);
	}
	const parsed = eventSchema.safeParse(input);
	if (!parsed.success)
		return reject(
			"invalid_event",
			parsed.error.issues.slice(0, 10).map((issue) => [...issue.path, issue.code].join(".")),
		);
	if (!Number.isFinite(Date.parse(parsed.data.timestamp)))
		return reject("invalid_event", ["timestamp.invalid_date"]);
	return { row: transform(parsed.data) };
}

export async function processBatch(
	{
		batch,
		resolveOffset,
		heartbeat,
		commitOffsetsIfNecessary,
		isRunning,
		isStale,
	}: EachBatchPayload,
	insert: (rows: Row[]) => Promise<unknown>,
	publish: (message: Message) => Promise<unknown>,
) {
	const active = () => isRunning() && !isStale();
	const source = { topic: batch.topic, partition: batch.partition };
	for (let i = 0; i < batch.messages.length; i += 1000) {
		if (!active()) return;
		const messages = batch.messages.slice(i, i + 1000);
		const rows: Row[] = [];
		for (const message of messages) {
			const result = classify(message, source);
			if ("row" in result) rows.push(result.row);
			else {
				await publish(result.dead);
				await heartbeat();
				if (!active()) return;
			}
		}
		if (rows.length) await insert(rows);
		if (!active()) return;
		// Resolve the contiguous chunk only after both destinations have acknowledged it.
		for (const message of messages) resolveOffset(message.offset);
		await commitOffsetsIfNecessary();
		await heartbeat();
	}
}
