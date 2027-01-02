import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";
import { z } from "zod";
import {
	category,
	partition,
	offset,
	scanLimit,
	timeoutMs,
	displayBytes,
	DlqError,
} from "./dlq.js";
import { dlqService, DlqTimeout } from "./dlq-service.js";

export function options(args: string[]) {
	const [command, ...rest] = args;
	const { values: v, tokens } = parseArgs({
		args: rest,
		tokens: true,
		options: {
			partition: { type: "string" },
			offset: { type: "string" },
			category: { type: "string" },
			limit: { type: "string" },
			"timeout-ms": { type: "string" },
			"show-payload": { type: "boolean" },
			stdin: { type: "boolean" },
			"dry-run": { type: "boolean" },
			confirm: { type: "boolean" },
		},
	});
	const names = tokens.map((t) => (t.kind === "option" ? t.name : ""));
	const list = command === "list",
		replay = command === "replay";
	if (
		!["list", "show", "replay"].includes(command) ||
		new Set(names).size !== names.length ||
		(list
			? v.partition !== undefined || v.offset !== undefined
			: v.category !== undefined || v.limit !== undefined) ||
		(replay
			? !!v.confirm === !!v["dry-run"] || v["show-payload"]
			: v.confirm || v["dry-run"] || v.stdin) ||
		(list && v["show-payload"])
	)
		throw Error();
	const integer = z
		.string()
		.regex(/^(0|[1-9]\d*)$/)
		.transform(Number);
	return {
		command,
		selection: list
			? undefined
			: {
					partition: partition.parse(integer.parse(v.partition)),
					offset: offset.parse(v.offset),
				},
		category: category.optional().parse(v.category),
		limit: integer.pipe(scanLimit).parse(v.limit ?? "50"),
		timeout: integer.pipe(timeoutMs).parse(v["timeout-ms"] ?? "20000"),
		showPayload: v["show-payload"],
		stdin: v.stdin,
		confirm: v.confirm,
	};
}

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
async function stdin() {
	const chunks: Buffer[] = [];
	let size = 0;
	for await (const chunk of process.stdin) {
		size += chunk.length;
		if (size > 1500000) throw new DlqError("Correction exceeds input limit");
		chunks.push(chunk);
	}
	return Buffer.concat(chunks);
}

async function main() {
	const args = argumentsForCli();
	const output = (data: unknown) => console.log(JSON.stringify(data));
	const settings = { timeoutMs: args.timeout };
	try {
		if (args.command === "list") {
			await dlqService.list({
				...settings,
				category: args.category,
				limit: args.limit,
				onRecord: output,
			});
		} else if (args.selection) {
			if (args.command === "show") {
				if (args.showPayload) {
					const { key, payload, ...metadata } = await dlqService.original(
						args.selection,
						settings,
					);
					output({ ...metadata, key: displayBytes(key), payload: displayBytes(payload) });
				} else output(await dlqService.get(args.selection, settings));
			} else {
				output(
					await dlqService.replay(args.selection, {
						...settings,
						corrected: args.stdin ? stdin : undefined,
						confirm: !!args.confirm,
					}),
				);
			}
		}
	} catch (error) {
		console.error(error instanceof DlqError ? error.message : "DLQ operation failed");
		if (error instanceof DlqTimeout) process.exit(1);
		process.exitCode = 1;
		if (args.stdin) process.stdin.destroy();
	}
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) await main();
