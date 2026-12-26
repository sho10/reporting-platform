import { Kafka } from "kafkajs";
import { createClient } from "@clickhouse/client";
export const topic = "reporting.events.v1";
export const kafka = new Kafka({
	clientId: "reporting",
	brokers: (process.env.KAFKA_BROKERS || "localhost:9092").split(","),
});
export const db = createClient({
	url: process.env.CLICKHOUSE_URL || "http://localhost:8123",
	username: process.env.CLICKHOUSE_USER || "reporting",
	password: process.env.CLICKHOUSE_PASSWORD || "local-dev-only",
	database: "reporting",
	request_timeout: 30000,
});
export async function ensureTopic() {
	const admin = kafka.admin();
	await admin.connect();
	try {
		await admin.createTopics({ topics: [{ topic, numPartitions: 3, replicationFactor: 1 }] });
	} finally {
		await admin.disconnect();
	}
}
