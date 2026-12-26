import { z } from "zod";
export const eventSchema = z
	.object({
		id: z.string().uuid(),
		accountId: z.string().min(1).max(128),
		eventType: z.string().min(1).max(128),
		duration: z.number().finite().min(0).max(86400000),
		status: z.number().int().min(100).max(599),
		timestamp: z.string().datetime({ offset: true }),
	})
	.strict();
export const batchSchema = z.array(eventSchema).min(1).max(1000);
export type Event = z.infer<typeof eventSchema>;
export const filtersSchema = z
	.object({
		from: z.string().datetime({ offset: true }),
		to: z.string().datetime({ offset: true }),
		accountId: z.string().max(128).default(""),
		eventType: z.string().max(128).default(""),
		bucket: z.enum(["minute", "hour", "day"]).default("hour"),
	})
	.refine(
		(v) =>
			Date.parse(v.to) > Date.parse(v.from) &&
			Date.parse(v.to) - Date.parse(v.from) <= 31 * 86400000,
		{ message: "Range must be positive and at most 31 days" },
	);
export function transform(e: Event) {
	return {
		id: e.id,
		account_id: e.accountId,
		event_type: e.eventType,
		duration: e.duration,
		status: e.status,
		timestamp: new Date(e.timestamp).toISOString().replace("T", " ").replace("Z", ""),
	};
}
