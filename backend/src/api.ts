import express from "express";
import { createClient } from "redis";
import { createHash, timingSafeEqual } from "node:crypto";
import { batchSchema, filtersSchema } from "./schema.js";
import { db, kafka, topic, ensureTopic } from "./clients.js";

const app = express();
app.disable("x-powered-by");
app.use(express.json({ limit: "1mb" }));
const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
const redis = createClient({
	url: process.env.REDIS_URL || "redis://localhost:6379",
	disableOfflineQueue: true,
});

redis.on("error", (e) => console.error("Redis:", e.message));
void redis.connect().catch(console.error);
const key = process.env.INGEST_API_KEY || "local-dev-key";

app.get("/api/health", (_req, res) => res.json({ status: "ok" }));
app.post("/api/events", async (req, res, next) => {
	try {
		const supplied = Buffer.from(req.get("x-api-key") || "");
		const expected = Buffer.from(key);
		if (supplied.length !== expected.length || !timingSafeEqual(supplied, expected)) {
			res.status(401).json({ error: "Unauthorized" });
			return;
		}
		const parsed = batchSchema.safeParse(req.body);
		if (!parsed.success) {
			res.status(400).json({ error: parsed.error.flatten() });
			return;
		}
		await producer.send({
			topic,
			acks: -1,
			messages: parsed.data.map((e) => ({ key: e.accountId, value: JSON.stringify(e) })),
		});
		res.status(202).json({ accepted: parsed.data.length });
	} catch (e) {
		next(e);
	}
});
const where = `timestamp >= parseDateTime64BestEffort({from:String}) AND timestamp < parseDateTime64BestEffort({to:String}) AND ({accountId:String} = '' OR account_id = {accountId:String}) AND ({eventType:String} = '' OR event_type = {eventType:String})`;
const metrics = `count() AS events, avg(duration) AS average_ms, quantile(0.95)(duration) AS p95_ms, countIf(status >= 400) AS errors`;
app.get("/api/reports", async (req, res, next) => {
	try {
		const p = filtersSchema.safeParse(req.query);
		if (!p.success) {
			res.status(400).json({ error: p.error.flatten() });
			return;
		}
		const { bucket, ...params } = p.data;
		const cacheKey =
			"report:" + createHash("sha256").update(JSON.stringify(p.data)).digest("hex");
		const cached = await redis.get(cacheKey).catch(() => null);
		if (cached) {
			res.json(JSON.parse(cached));
			return;
		}
		const interval = { minute: "toStartOfMinute", hour: "toStartOfHour", day: "toStartOfDay" }[
			bucket
		];
		const query = async (sql: string) =>
			(await db.query({ query: sql, query_params: params, format: "JSONEachRow" })).json<
				Record<string, unknown>
			>();
		const [summary, series, types] = await Promise.all([
			query(`SELECT ${metrics} FROM events FINAL WHERE ${where}`),
			query(
				`SELECT ${interval}(timestamp) AS time, ${metrics} FROM events FINAL WHERE ${where} GROUP BY time ORDER BY time`,
			),
			query(
				`SELECT event_type, ${metrics} FROM events FINAL WHERE ${where} GROUP BY event_type ORDER BY events DESC LIMIT 50`,
			),
		]);
		const result = { summary: summary[0], series, types };
		await redis.setEx(cacheKey, 10, JSON.stringify(result)).catch(() => {});
		res.json(result);
	} catch (e) {
		next(e);
	}
});
app.get("/api/reports/export", async (req, res, next) => {
	try {
		const p = filtersSchema.safeParse(req.query);
		if (!p.success) {
			res.status(400).json({ error: p.error.flatten() });
			return;
		}
		const result = await db.query({
			query: `SELECT id, concat(char(39),account_id) AS account_id, concat(char(39),event_type) AS event_type, duration,status,timestamp FROM events FINAL WHERE ${where} ORDER BY timestamp DESC LIMIT 100000`,
			query_params: p.data,
			format: "CSVWithNames",
		});
		res.attachment("events.csv");
		res.type("text/csv");
		const stream = result.stream();
		req.on("aborted", () => stream.destroy());
		res.on("close", () => stream.destroy());
		for await (const rows of stream) {
			for (const row of rows) {
				if (!res.write(row.text + "\n"))
					await new Promise<void>((resolve) => {
						res.once("drain", resolve);
						res.once("close", resolve);
					});
			}
		}
		res.end();
	} catch (e) {
		if (res.headersSent) res.destroy();
		else next(e);
	}
});
app.use(
	(err: unknown, _req: express.Request, res: express.Response, _next: express.NextFunction) => {
		console.error(err);
		res.status(500).json({ error: "Request failed" });
	},
);

await ensureTopic();
await producer.connect();

const server = app.listen(3000, "0.0.0.0", () => console.log("API ready"));

for (const signal of ["SIGTERM", "SIGINT"])
	process.once(signal, () => {
		server.close(async () => {
			await producer.disconnect();
			await db.close();
			if (redis.isOpen) await redis.disconnect();
			process.exit(0);
		});
	});
