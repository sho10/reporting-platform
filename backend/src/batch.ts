import { setTimeout as delay } from "node:timers/promises";
import { backoff, type Failure, type Retries } from "./retry.js";
import type { EachBatchPayload, KafkaMessage, Message } from "kafkajs";
import { eventSchema, transform } from "./schema.js";

type Row = ReturnType<typeof transform>;
type Source = { topic: string; partition: number };
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

function deadLetter(
	message: KafkaMessage,
	source: Source,
	category: string,
	details: string[],
	failure?: Failure,
): Message {
	const { key, value, offset, timestamp } = message;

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
		...(failure && {
			attempts: failure.attempts,
			firstFailedAt: failure.firstFailedAt,
			lastFailedAt: failure.lastFailedAt,
		}),
		details,
		failedAt: new Date().toISOString(),
	};
	return { key: id, value: JSON.stringify(record) };
}
function classify(message: KafkaMessage, source: Source): { row: Row } | { dead: Message } {
	const { value } = message;
	const reject = (category: string, details: string[]) => ({
		dead: deadLetter(message, source, category, details),
	});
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

type Entry = { message: KafkaMessage; row: Row; key: string };
type Insert = (rows: Row[]) => Promise<unknown>;
type Publish = (message: Message) => Promise<unknown>;

async function sleep(ms: number, signal: AbortSignal) {
	try {
		await delay(ms, undefined, { signal });
	} catch (error) {
		if (!signal.aborted) throw error;
	}
}

async function deliver(
	entries: Entry[],
	source: Source,
	insert: Insert,
	publish: Publish,
	retries: Retries,
	active: () => boolean,
	heartbeat: () => Promise<void>,
) {
	const { store, policy, signal, now = Date.now } = retries;
	const states = await store.read(entries.map((e) => e.key));
	const dirty: string[] = [];
	async function attempt(group: Entry[], previous: Failure | null) {
		try {
			await insert(group.map((e) => e.row));
			return null;
		} catch {
			const time = now();
			const timestamp = new Date(time).toISOString();
			const attempts = (previous?.attempts ?? 0) + 1;
			const failure = {
				attempts,
				firstFailedAt: previous?.firstFailedAt ?? timestamp,
				lastFailedAt: timestamp,
				nextAttemptAt: time + backoff(policy, attempts, retries.random),
			};
			await store.save(
				group.map((e) => e.key),
				previous,
				failure,
			);
			return failure;
		}
	}

	for (let i = 0; i < entries.length && active();) {
		let end = i + 1;
		let failure = states[i];
		// Keep consecutive fresh events in one insert. A failed insert consumes
		// one attempt per row. Subsequent attempts isolate rows in source order.
		if (!failure) {
			while (end < entries.length && !states[end]) end++;
			failure = await attempt(entries.slice(i, end), null);
			if (!failure) {
				i = end;
				continue;
			}
		}
		for (; i < end && active(); i++) {
			const entry = entries[i];
			dirty.push(entry.key);
			let state: Failure | null = failure;
			while (state && active()) {
				await heartbeat();
				if (!active()) return dirty;
				if (state.attempts >= policy.attempts) {
					await publish(
						deadLetter(
							entry.message,
							source,
							"retry_exhausted",
							["clickhouse_insert_failed"],
							state,
						),
					);
					break;
				}
				const remaining = state.nextAttemptAt - now();
				if (remaining > 0) {
					const ms = Math.min(500, remaining);
					if (retries.sleep) await retries.sleep(ms);
					else await sleep(ms, signal);
					continue;
				}
				state = await attempt([entry], state);
			}
		}
	}
	return dirty;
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
	insert: Insert,
	publish: Publish,
	retries?: Retries,
) {
	const active = () => isRunning() && !isStale() && !retries?.signal.aborted;
	const source = { topic: batch.topic, partition: batch.partition };
	for (let i = 0; i < batch.messages.length; i += 1000) {
		if (!active()) return;
		const messages = batch.messages.slice(i, i + 1000);
		const rows: Entry[] = [];
		for (const message of messages) {
			const result = classify(message, source);
			if ("row" in result)
				rows.push({
					message,
					row: result.row,
					key: `processing-retry:${source.topic}:${source.partition}:${message.offset}`,
				});
			else {
				await publish(result.dead);
				await heartbeat();
				if (!active()) return;
			}
		}
		let dirty: string[] = [];
		if (rows.length) {
			if (retries)
				dirty = await deliver(rows, source, insert, publish, retries, active, heartbeat);
			else await insert(rows.map((e) => e.row));
		}
		if (!active()) return;
		// Resolve the contiguous chunk only after both destinations have acknowledged it.
		for (const message of messages) resolveOffset(message.offset);
		// Passing explicit offsets forces a broker commit even without auto-commit thresholds.
		const offset = String(BigInt(messages[messages.length - 1].offset) + 1n);
		await commitOffsetsIfNecessary({
			topics: [
				{ topic: source.topic, partitions: [{ partition: source.partition, offset }] },
			],
		});
		if (retries && dirty.length) await retries.store.clear(dirty);
		await heartbeat();
	}
}
