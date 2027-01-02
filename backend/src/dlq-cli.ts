import { randomUUID } from "node:crypto";
import { logLevel, Partitioners } from "kafkajs";
import { dlqTopic, kafka, topic } from "./clients.js";
import { CliError, displayBytes, options, parseRecord, replay, type Letter } from "./dlq.js";

kafka.logger().setLogLevel(logLevel.NOTHING);
function argumentsForCli() {
	try {
		return options(process.argv.slice(2));
	} catch {
		console.error(
			"Usage: dlq list [--category NAME] [--limit N] | show --partition P --offset O [--show-payload] | replay --partition P --offset O [--stdin] (--dry-run | --confirm) [--timeout-ms N]",
		);
		process.exit(2);
	}
}
const args = argumentsForCli();
const output = (data: unknown) => console.log(JSON.stringify(data));
async function inspect() {
	const admin = kafka.admin();
	const ends = new Map<number, bigint>();
	try {
		await admin.connect();
		const topics = await admin.listTopics();
		if (!topics.includes(dlqTopic) || (args.command === "replay" && !topics.includes(topic)))
			throw new CliError("Required Kafka topic missing");
		for (const { partition, low, high } of await admin.fetchTopicOffsets(dlqTopic)) {
			if (args.selection) {
				if (partition !== args.selection.partition) continue;
				const target = BigInt(args.selection.offset);
				if (target < BigInt(low) || target >= BigInt(high)) continue;
			}
			if (low !== high) ends.set(partition, BigInt(high));
		}
	} finally {
		await admin.disconnect();
	}
	if (!ends.size) return;

	const consumer = kafka.consumer({
		groupId: `reporting-dlq-inspect-${randomUUID()}`,
		allowAutoTopicCreation: false,
		maxBytesPerPartition: 2097152,
		maxWaitTimeInMs: 200,
	});
	let count = 0,
		finished = false;
	let resolve!: (letter: Letter | undefined) => void;
	let reject!: (error: unknown) => void;
	const promise = new Promise<Letter | undefined>((ok, fail) => {
		resolve = ok;
		reject = fail;
	});
	consumer.on(consumer.events.CRASH, () => reject(new CliError("Inspection failed")));
	try {
		await consumer.connect();
		await consumer.subscribe({ topic: dlqTopic, fromBeginning: true });
		await consumer.run({
			autoCommit: false,
			eachMessage: async ({ partition, message, pause }) => {
				const end = ends.get(partition);
				if (finished || !end) {
					pause();
					return;
				}
				try {
					const n = BigInt(message.offset);
					if (args.selection) {
						if (n < BigInt(args.selection.offset)) return;
						const match =
							message.offset === args.selection.offset
								? parseRecord(message)
								: undefined;
						finished = true;
						resolve(match);
						return;
					}
					if (n < end) {
						const letter = parseRecord(message);
						if (!args.category || args.category === letter.metadata.category)
							output({
								dlqPartition: partition,
								dlqOffset: message.offset,
								...letter.metadata,
							});
						count++;
					}
					if (n + 1n >= end) {
						ends.delete(partition);
						pause();
					}
					if (!ends.size || count >= args.limit) {
						finished = true;
						resolve(undefined);
					}
				} catch (error) {
					finished = true;
					reject(error);
				}
			},
		});
		// With autoCommit disabled, seek only changes this reader's fetch position.
		if (args.selection) consumer.seek({ topic: dlqTopic, ...args.selection });
		return await promise;
	} finally {
		await consumer.disconnect();
	}
}

async function stdin() {
	const chunks: Buffer[] = [];
	let size = 0;
	for await (const chunk of process.stdin) {
		size += chunk.length;
		if (size > 1500000) throw new CliError("Correction exceeds input limit");
		chunks.push(chunk);
	}
	return Buffer.concat(chunks);
}

async function publish(key: Buffer | null, value: Buffer) {
	const producer = kafka.producer({
		idempotent: true,
		maxInFlightRequests: 1,
		allowAutoTopicCreation: false,
		createPartitioner: Partitioners.DefaultPartitioner,
	});
	try {
		await producer.connect();
		const [ack] = await producer.send({ topic, acks: -1, messages: [{ key, value }] });
		if (!ack?.baseOffset || ack.baseOffset === "-1") throw Error();
		return { partition: ack.partition, offset: ack.baseOffset };
	} finally {
		await producer.disconnect();
	}
}

// A process deadline also bounds stalled connections, group joins and stdin.
const timer = setTimeout(() => {
	console.error(
		args.confirm ? "Replay timed out. Publication unconfirmed." : "DLQ operation timed out.",
	);
	process.exit(1);
}, args.timeout);
try {
	const letter = await inspect();
	if (args.command !== "list") {
		if (!letter || !args.selection) throw new CliError("DLQ record not found");
		if (args.command === "show") {
			output({
				dlqPartition: args.selection.partition,
				dlqOffset: args.selection.offset,
				...letter.metadata,
				...(args.showPayload && {
					key: displayBytes(letter.key),
					payload: displayBytes(letter.payload),
				}),
			});
		} else
			output(
				await replay(
					letter,
					args.stdin ? await stdin() : undefined,
					!!args.confirm,
					publish,
				),
			);
	}
} catch (error) {
	console.error(error instanceof CliError ? error.message : "DLQ operation failed");
	process.exitCode = 1;
} finally {
	clearTimeout(timer);
}
