import { test } from "node:test";
import assert from "node:assert/strict";
import { batchSchema, transform, filtersSchema } from "../src/schema.js";
const event = {
	id: "550e8400-e29b-41d4-a716-446655440000",
	accountId: "demo",
	eventType: "login",
	duration: 20,
	status: 200,
	timestamp: "2026-01-01T08:00:00+08:00",
};
test("valid batch and UTC normalization", () => {
	assert.equal(transform(batchSchema.parse([event])[0]).timestamp, "2026-01-01 00:00:00.000");
});
test("invalid event and empty batch rejected", () => {
	assert.equal(batchSchema.safeParse([{ ...event, duration: -1 }]).success, false);
	assert.equal(batchSchema.safeParse([]).success, false);
});
test("invalid report range rejected", () => {
	assert.equal(
		filtersSchema.safeParse({ from: "2026-02-01T00:00:00Z", to: "2026-01-01T00:00:00Z" })
			.success,
		false,
	);
});
