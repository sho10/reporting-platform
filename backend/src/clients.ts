import { Kafka } from "kafkajs";
import { createClient, ClickHouseLogLevel } from "@clickhouse/client";
export const topic = "reporting.events.v1";

export const dlqTopic = `${topic}.dlq`;

const kafkaConfig = {
	clientId: "reporting",
	brokers: (process.env.KAFKA_BROKERS || "localhost:9092").split(","),
};
export const kafka = new Kafka(kafkaConfig);
// Keep inspection diagnostics out of callers' logs without muting the shared client.
export const inspectionKafka = new Kafka({ ...kafkaConfig, logCreator: () => () => {} });

export const db = createClient({
	url: process.env.CLICKHOUSE_URL || "http://localhost:8123",
	username: process.env.CLICKHOUSE_USER || "reporting",
	password: process.env.CLICKHOUSE_PASSWORD || "local-dev-only",
	database: "reporting",
	request_timeout: 30000,
	// Client diagnostics can include raw query and connection details.
	log: { level: ClickHouseLogLevel.OFF },
});

export async function ensureTopic() {
	const admin = kafka.admin();
	await admin.connect();
	try {
		// Separate calls also handle volumes where only the source already exists.
		const defaults = { numPartitions: 3, replicationFactor: 1 };
		const existing = await admin.listTopics();
		if (!existing.includes(topic))
			await admin.createTopics({ topics: [{ topic, ...defaults }] });
		if (existing.includes(dlqTopic)) return;
		await admin.createTopics({
			topics: [
				{
					topic: dlqTopic,
					...defaults,
					configEntries: [{ name: "max.message.bytes", value: String(2 * 1024 * 1024) }],
				},
			],
		});
	} finally {
		await admin.disconnect();
	}
}
