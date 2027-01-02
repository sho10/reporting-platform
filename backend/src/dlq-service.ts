import { randomUUID } from "node:crypto";
import { Partitioners, type Kafka } from "kafkajs";
import { z } from "zod";
import { dlqTopic, inspectionKafka, topic } from "./clients.js";
import {
	category,
	DlqError,
	parseRecord,
	replay,
	scanLimit,
	selection,
	timeoutMs,
	type Letter,
} from "./dlq.js";

export class DlqTimeout extends DlqError {}

type Selection = z.infer<typeof selection>;
type Metadata = Letter["metadata"] & { dlqPartition: number; dlqOffset: string };
type Settings = { signal?: AbortSignal; timeoutMs?: number };
type ListOptions = Settings & {
	limit?: number;
	category?: z.infer<typeof category>;
	onRecord?: (record: Metadata) => void;
};
type ReplayOptions = Settings & { confirm: boolean; corrected?: Buffer | (() => Promise<Buffer>) };

async function operation<T>(
	settings: Settings,
	work: (signal: AbortSignal) => Promise<T>,
	confirmed = false,
) {
	const timeout = timeoutMs.safeParse(settings.timeoutMs ?? 20000);
	if (!timeout.success) throw new DlqError("Invalid DLQ timeout");
	const deadline = new AbortController();
	const timer = setTimeout(() => deadline.abort(), timeout.data);
	const signal = settings.signal
		? AbortSignal.any([deadline.signal, settings.signal])
		: deadline.signal;
	try {
		signal.throwIfAborted();
		return await work(signal);
	} catch (error) {
		if (signal.aborted) {
			if (deadline.signal.aborted)
				throw new DlqTimeout(
					confirmed
						? "Replay timed out. Publication unconfirmed."
						: "DLQ operation timed out.",
				);
			throw new DlqError(
				confirmed
					? "Replay cancelled. Publication unconfirmed."
					: "DLQ operation cancelled.",
			);
		}
		throw error instanceof DlqError ? error : new DlqError("DLQ operation failed");
	} finally {
		clearTimeout(timer);
	}
}

// KafkaJS does not take an AbortSignal. Stop waiting at the deadline even if
// socket shutdown is pending. Always observe late rejections.
function wait<T>(signal: AbortSignal, pending: Promise<T>) {
	return new Promise<T>((resolve, reject) => {
		const abort = () => reject(signal.reason);
		if (signal.aborted) abort();
		else signal.addEventListener("abort", abort, { once: true });
		pending.then(resolve, reject).finally(() => signal.removeEventListener("abort", abort));
	});
}

type Client = { connect(): Promise<unknown>; disconnect(): Promise<unknown> };
async function connected<T>(client: Client, signal: AbortSignal, work: () => Promise<T>) {
	signal.throwIfAborted();
	try {
		await start(client, signal, client.connect());
		signal.throwIfAborted();
		return await work();
	} finally {
		await wait(signal, client.disconnect());
	}
}

// A late connect or group join can reopen a client after cancellation.
async function start(client: Client, signal: AbortSignal, pending: Promise<unknown>) {
	await wait(
		signal,
		pending.then(async () => {
			if (signal.aborted) await client.disconnect();
		}),
	);
}

export function createDlqService(
	kafka: Pick<Kafka, "admin" | "consumer" | "producer"> = inspectionKafka,
) {
	async function inspect(
		signal: AbortSignal,
		limit: number,
		at?: Selection,
		forReplay = false,
		visit?: (row: Metadata) => void,
	) {
		const admin = kafka.admin();
		const ends = new Map<number, bigint>();
		await connected(admin, signal, async () => {
			const topics = await wait(signal, admin.listTopics());
			if (!topics.includes(dlqTopic) || (forReplay && !topics.includes(topic)))
				throw new DlqError("Required Kafka topic missing");
			const offsets = await wait(signal, admin.fetchTopicOffsets(dlqTopic));
			for (const { partition, low, high } of offsets) {
				if (
					at &&
					(partition !== at.partition ||
						BigInt(at.offset) < BigInt(low) ||
						BigInt(at.offset) >= BigInt(high))
				)
					continue;
				if (low !== high) ends.set(partition, BigInt(high));
			}
		});
		if (!ends.size) return;
		const consumer = kafka.consumer({
			groupId: `reporting-dlq-inspect-${randomUUID()}`,
			allowAutoTopicCreation: false,
			maxBytesPerPartition: 2097152,
			maxWaitTimeInMs: 200,
		});
		return connected(consumer, signal, async () => {
			await wait(signal, consumer.subscribe({ topic: dlqTopic, fromBeginning: true }));
			let count = 0,
				finished = false;
			const result = new Promise<Letter | undefined>((resolve, reject) => {
				consumer.on(consumer.events.CRASH, () => reject(new DlqError("Inspection failed")));
				const running = consumer.run({
					autoCommit: false,
					eachMessage: async ({ partition, message, pause }) => {
						const end = ends.get(partition);
						if (signal.aborted || finished) return;
						if (!end) {
							pause();
							return;
						}
						try {
							const n = BigInt(message.offset);
							if (at) {
								if (n < BigInt(at.offset)) return;
								finished = true;
								resolve(
									message.offset === at.offset ? parseRecord(message) : undefined,
								);
								return;
							}
							if (n < end) {
								const { metadata } = parseRecord(message);
								visit?.({
									dlqPartition: partition,
									dlqOffset: message.offset,
									...metadata,
								});
								count++;
							}
							if (n + 1n >= end) {
								ends.delete(partition);
								pause();
							}
							if (!ends.size || count >= limit) {
								finished = true;
								resolve(undefined);
							}
						} catch (error) {
							finished = true;
							reject(error);
						}
					},
				});
				start(consumer, signal, running)
					.then(() => {
						// autoCommit is off, so this only changes the local fetch position.
						if (at && !finished && !signal.aborted)
							consumer.seek({ topic: dlqTopic, ...at });
					})
					.catch(reject);
			});
			try {
				return await wait(signal, result);
			} finally {
				finished = true;
			}
		});
	}

	async function selected(signal: AbortSignal, input: Selection, forReplay = false) {
		const at = selection.parse(input);
		const letter = await inspect(signal, 1, at, forReplay);
		if (!letter) throw new DlqError("DLQ record not found");
		return {
			letter,
			metadata: { dlqPartition: at.partition, dlqOffset: at.offset, ...letter.metadata },
		};
	}

	async function publish(signal: AbortSignal, key: Buffer | null, value: Buffer) {
		signal.throwIfAborted();
		const producer = kafka.producer({
			idempotent: true,
			maxInFlightRequests: 1,
			allowAutoTopicCreation: false,
			createPartitioner: Partitioners.DefaultPartitioner,
		});
		return connected(producer, signal, async () => {
			signal.throwIfAborted();
			const [ack] = await wait(
				signal,
				producer.send({ topic, acks: -1, messages: [{ key, value }] }),
			);
			if (!ack?.baseOffset || ack.baseOffset === "-1") throw Error();
			return { partition: ack.partition, offset: ack.baseOffset };
		});
	}

	return {
		list(options: ListOptions = {}) {
			return operation(options, async (signal) => {
				const limit = scanLimit.parse(options.limit ?? 50);
				const filter = category.optional().parse(options.category);
				const rows: Metadata[] = [];
				await inspect(signal, limit, undefined, false, (row) => {
					if (!filter || row.category === filter) {
						rows.push(row);
						options.onRecord?.(row);
					}
				});
				return rows;
			});
		},
		get(at: Selection, settings: Settings = {}) {
			return operation(settings, async (signal) => (await selected(signal, at)).metadata);
		},
		original(at: Selection, settings: Settings = {}) {
			return operation(settings, async (signal) => {
				const { letter, metadata } = await selected(signal, at);
				return { ...metadata, key: letter.key, payload: letter.payload };
			});
		},
		replay(at: Selection, options: ReplayOptions) {
			const { confirm, corrected } = options;
			return operation(
				options,
				async (signal) => {
					if (typeof confirm !== "boolean")
						throw new DlqError("Explicit replay mode required");
					const { letter } = await selected(signal, at, true);
					const value =
						typeof corrected === "function"
							? await wait(signal, corrected())
							: corrected;
					return replay(letter, value, confirm, (key, body) =>
						publish(signal, key, body),
					);
				},
				confirm === true,
			);
		},
	};
}

export const dlqService = createDlqService();
