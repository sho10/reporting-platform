import { createClient } from "redis";
import { z } from "zod";

export function retryConfig(env: NodeJS.ProcessEnv = process.env) {
	function setting(name: string, fallback: number, limit = 2147483647) {
		const value = env[name] ?? String(fallback);
		if (!/^[1-9]\d*$/.test(value) || Number(value) > limit) throw Error("Invalid " + name);
		return Number(value);
	}
	const attempts = setting("PROCESSING_MAX_ATTEMPTS", 4, 100);
	const initial = setting("PROCESSING_INITIAL_DELAY_MS", 1000);
	const maximum = setting("PROCESSING_MAX_DELAY_MS", 30000);
	if (initial > maximum) throw Error("Initial processing delay exceeds maximum");
	return { attempts, initial, maximum };
}
export type Policy = ReturnType<typeof retryConfig>;
export function backoff(policy: Policy, failures: number, random = Math.random) {
	const ceiling = Math.min(policy.maximum, policy.initial * 2 ** (failures - 1));
	return Math.ceil(ceiling * (0.8 + 0.2 * random()));
}

const schema = z.object({
	attempts: z.number().int().positive(),
	firstFailedAt: z.string().datetime(),
	lastFailedAt: z.string().datetime(),
	nextAttemptAt: z.number().int().nonnegative(),
});
export type Failure = z.infer<typeof schema>;
export interface RetryStore {
	read(keys: string[]): Promise<(Failure | null)[]>;
	save(keys: string[], previous: Failure | null, next: Failure): Promise<void>;
	clear(keys: string[]): Promise<void>;
}
export type Retries = {
	store: RetryStore;
	policy: Policy;
	signal: AbortSignal;
	now?: () => number;
	sleep?: (ms: number) => Promise<void>;
	random?: () => number;
};

// One round trip for the whole chunk. GET also rejects wrong-type keys,
// which MGET would silently return as missing retry state.
const readGroup = `
local values = {}
for i, key in ipairs(KEYS) do values[i] = redis.call('GET', key) end
return values`;

// Compare the whole failed group before writing, so stale consumers cannot
// overwrite a newer failure count or recreate state from a previous attempt.
const update = `
for _, key in ipairs(KEYS) do
  if (redis.call('GET', key) or '') ~= ARGV[1] then return 0 end
end
for _, key in ipairs(KEYS) do redis.call('SET', key, ARGV[2]) end
return 1`;

export function retryClient() {
	const client = createClient({
		url: process.env.REDIS_URL || "redis://localhost:6379",
		disableOfflineQueue: true,
		socket: { reconnectStrategy: false },
	});
	client.on("error", () => console.error("Retry store unavailable"));
	async function guarded<T>(operation: () => Promise<T>) {
		try {
			return await operation();
		} catch {
			throw Error("Retry store operation failed");
		}
	}
	const store: RetryStore = {
		read: (keys) =>
			guarded(async () => {
				const values = z
					.array(z.string().nullable())
					.length(keys.length)
					.parse(await client.eval(readGroup, { keys }));
				return values.map((value) =>
					value === null ? null : schema.parse(JSON.parse(value)),
				);
			}),
		save: (keys, previous, next) =>
			guarded(async () => {
				const result = await client.eval(update, {
					keys,
					arguments: [previous ? JSON.stringify(previous) : "", JSON.stringify(next)],
				});
				if (result !== 1) throw Error("Retry state changed");
			}),
		clear: (keys) =>
			guarded(async () => {
				await client.del(keys);
			}),
	};
	return {
		store,
		connect: () => guarded(() => client.connect()),
		close: async () => {
			if (client.isOpen) await client.disconnect();
		},
	};
}
