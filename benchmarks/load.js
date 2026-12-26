import http from "k6/http";
import { check } from "k6";
function randomUUID() {
	return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
		const r = (Math.random() * 16) | 0;
		return (c === "x" ? r : (r & 3) | 8).toString(16);
	});
}
export const options = {
	vus: 5,
	duration: "30s",
	thresholds: { http_req_failed: ["rate<0.01"], http_req_duration: ["p(95)<1000"] },
};
export default function () {
	const events = Array.from({ length: 100 }, () => ({
		id: randomUUID(),
		accountId: "demo-" + (__VU % 3),
		eventType: ["login", "item.updated", "item.created"][Math.floor(Math.random() * 3)],
		duration: Math.random() * 500,
		status: Math.random() < 0.05 ? 500 : 200,
		timestamp: new Date().toISOString(),
	}));
	const r = http.post(
		(__ENV.API_URL || "http://localhost:3000") + "/api/events",
		JSON.stringify(events),
		{
			headers: {
				"Content-Type": "application/json",
				"x-api-key": __ENV.INGEST_API_KEY || "local-dev-key",
			},
		},
	);
	check(r, { accepted: (r) => r.status === 202 });
}
