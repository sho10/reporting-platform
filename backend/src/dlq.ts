import { z } from "zod";
import { topic } from "./clients.js";
import { eventSchema } from "./schema.js";

export class DlqError extends Error {}
export const category = z.enum([
	"empty_value",
	"malformed_json",
	"invalid_event",
	"retry_exhausted",
]);
export const partition = z.number().int().nonnegative().max(2147483647);
export const offset = z
	.string()
	.regex(/^(0|[1-9]\d{0,18})$/)
	.refine((s) => BigInt(s) <= 9223372036854775807n);
export const scanLimit = z.number().int().min(1).max(1000);
export const timeoutMs = z.number().int().min(1).max(120000);
export const selection = z.object({ partition, offset }).strict();
const bytes = z
	.string()
	.refine((s) => Buffer.from(s, "base64").toString("base64") === s)
	.nullable();
const base = z.object({
	id: z.string(),
	topic: z.literal(topic),
	partition,
	offset,
	timestamp: z.string().regex(/^-?\d{1,19}$/),
	keyBase64: bytes,
	payloadBase64: bytes,
	failedAt: z.string().datetime(),
});
const envelope = z.discriminatedUnion("category", [
	base
		.extend({
			category: z.literal("empty_value"),
			details: z.tuple([z.enum(["null", "empty"])]),
		})
		.strict(),
	base
		.extend({
			category: z.literal("malformed_json"),
			details: z.tuple([z.literal("invalid_utf8_or_json")]),
		})
		.strict(),
	base
		.extend({
			category: z.literal("invalid_event"),
			details: z
				.array(
					z
						.string()
						.regex(
							/^(?:(?:id|accountId|eventType|duration|status|timestamp)\.)?(?:invalid_date|invalid_type|invalid_string|too_small|too_big|not_finite|unrecognized_keys)$/,
						),
				)
				.min(1)
				.max(10),
		})
		.strict(),
	base
		.extend({
			category: z.literal("retry_exhausted"),
			details: z.tuple([z.literal("clickhouse_insert_failed")]),
			attempts: z.number().int().positive().safe(),
			firstFailedAt: z.string().datetime(),
			lastFailedAt: z.string().datetime(),
		})
		.strict(),
]);
const utf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
function decode(s: string | null) {
	return s === null ? null : Buffer.from(s, "base64");
}
export function parseRecord(message: { key: Buffer | null; value: Buffer | null }) {
	try {
		if (!message.value || message.value.length > 2097152) throw Error();
		const { keyBase64, payloadBase64, ...metadata } = envelope.parse(
			JSON.parse(utf8.decode(message.value)),
		);
		const { id, topic, partition, offset, category } = metadata;
		const key = decode(keyBase64),
			payload = decode(payloadBase64);
		if (
			id !== `${topic}:${partition}:${offset}` ||
			!message.key?.equals(Buffer.from(id)) ||
			(key?.length ?? 0) + (payload?.length ?? 0) > 1500000 ||
			(category === "empty_value") !== !payload?.length
		)
			throw Error();
		return { metadata, key, payload };
	} catch {
		throw new DlqError("Invalid DLQ envelope");
	}
}
export type Letter = ReturnType<typeof parseRecord>;
export function displayBytes(value: Buffer | null) {
	if (value === null) return null;
	const base64 = value.toString("base64");
	try {
		return { base64, utf8: utf8.decode(value) };
	} catch {
		return { base64, utf8: null };
	}
}

export async function replay(
	letter: Letter,
	corrected: Buffer | undefined,
	confirm: boolean,
	publish: (key: Buffer | null, value: Buffer) => Promise<{ partition: number; offset: string }>,
) {
	const original = letter.metadata.category === "retry_exhausted";
	if (original !== (corrected === undefined))
		throw new DlqError("Only validation failures require and accept --stdin");
	const value = corrected ?? letter.payload;
	if (!value || value.length > 1500000) throw new DlqError("Missing or oversized event");
	let event;
	try {
		event = eventSchema.parse(JSON.parse(utf8.decode(value)));
		if (!Number.isFinite(Date.parse(event.timestamp))) throw Error();
	} catch {
		throw new DlqError("Invalid replay event");
	}
	const key = original ? letter.key : Buffer.from(event.accountId);
	if (!confirm) return { status: "dry-run" as const, id: letter.metadata.id };
	try {
		const result = await publish(key, original ? value : Buffer.from(JSON.stringify(event)));
		return {
			status: "kafka_acknowledged" as const,
			id: letter.metadata.id,
			topic,
			...result,
			ingestionVerified: false,
		};
	} catch {
		throw new DlqError("Kafka publication unconfirmed. Check before retrying.");
	}
}
