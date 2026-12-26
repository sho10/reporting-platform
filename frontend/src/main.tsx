import React, { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import {
	ResponsiveContainer,
	LineChart,
	Line,
	XAxis,
	YAxis,
	Tooltip,
	CartesianGrid,
} from "recharts";
import "./style.css";
type Metrics = {
	events: string | number;
	average_ms: number | null;
	p95_ms: number | null;
	errors: string | number;
};
type Report = {
	summary: Metrics;
	series: (Metrics & { time: string })[];
	types: (Metrics & { event_type: string })[];
};
function App() {
	const [hours, setHours] = useState("24"),
		[account, setAccount] = useState(""),
		[event, setEvent] = useState(""),
		[report, setReport] = useState<Report | null>(null),
		[error, setError] = useState(""),
		[updated, setUpdated] = useState("");
	const [query, setQuery] = useState("");
	useEffect(() => {
		let active = true;
		let controller: AbortController | undefined;
		const refresh = async () => {
			controller?.abort();
			controller = new AbortController();
			const to = new Date(Math.floor(Date.now() / 15000) * 15000);
			const from = new Date(+to - Number(hours) * 3600000);
			const q = new URLSearchParams({
				from: from.toISOString(),
				to: to.toISOString(),
				accountId: account,
				eventType: event,
				bucket: Number(hours) <= 2 ? "minute" : Number(hours) > 72 ? "day" : "hour",
			}).toString();
			try {
				const response = await fetch("/api/reports?" + q, { signal: controller.signal });
				if (!response.ok) throw Error("Report request failed");
				const data = await response.json();
				if (active) {
					setReport(data);
					setQuery(q);
					setUpdated(new Date().toLocaleTimeString());
					setError("");
				}
			} catch (e) {
				if (active && !(e instanceof DOMException && e.name === "AbortError"))
					setError(String(e));
			}
		};
		void refresh();
		const timer = setInterval(refresh, 15000);
		return () => {
			active = false;
			controller?.abort();
			clearInterval(timer);
		};
	}, [hours, account, event]);
	const s = report?.summary;
	const fmt = (n: number | null | undefined) =>
		n == null || !Number.isFinite(n) ? "—" : n.toFixed(1) + " ms";
	return (
		<main>
			<header>
				<div>
					<small>EVENT ANALYTICS / LIVE REPORTING</small>
					<h1>Reporting overview</h1>
					<p>Explore incoming events and application performance.</p>
				</div>
				<a className="button" href={query ? "/api/reports/export?" + query : undefined}>
					Export CSV
				</a>
			</header>
			<section className="filters">
				<label>
					Time range
					<select value={hours} onChange={(e) => setHours(e.target.value)}>
						<option value="1">Last hour</option>
						<option value="24">Last 24 hours</option>
						<option value="168">Last 7 days</option>
					</select>
				</label>
				<label>
					Account ID
					<input
						value={account}
						onChange={(e) => setAccount(e.target.value)}
						placeholder="All accounts"
					/>
				</label>
				<label>
					Event type
					<input
						value={event}
						onChange={(e) => setEvent(e.target.value)}
						placeholder="All events"
					/>
				</label>
			</section>
			{error && <p role="alert">{error}</p>}
			<div className="cards">
				{[
					["Total events", s ? Number(s.events).toLocaleString() : "—"],
					["Average latency", fmt(s?.average_ms)],
					["P95 latency", fmt(s?.p95_ms)],
					[
						"Error rate",
						s && Number(s.events)
							? ((100 * Number(s.errors)) / Number(s.events)).toFixed(2) + "%"
							: "—",
					],
				].map(([label, value]) => (
					<section key={label}>
						<small>{label}</small>
						<h2>{value}</h2>
					</section>
				))}
			</div>
			<section>
				<h2>Event volume</h2>
				<small>Auto-refresh every 15 seconds {updated && " · Updated " + updated}</small>
				<div style={{ height: 300 }}>
					<ResponsiveContainer>
						<LineChart
							data={
								report?.series.map((x) => ({ ...x, events: Number(x.events) })) ||
								[]
							}
						>
							<CartesianGrid strokeDasharray="3 3" />
							<XAxis dataKey="time" minTickGap={45} />
							<YAxis />
							<Tooltip />
							<Line type="monotone" dataKey="events" stroke="#2563eb" dot={false} />
						</LineChart>
					</ResponsiveContainer>
				</div>
			</section>
			<section>
				<h2>Event breakdown</h2>
				<div className="table">
					<table>
						<thead>
							<tr>
								<th>Event type</th>
								<th>Events</th>
								<th>Average latency</th>
								<th>P95</th>
								<th>Errors</th>
							</tr>
						</thead>
						<tbody>
							{report?.types.map((t) => (
								<tr key={t.event_type}>
									<td>{t.event_type}</td>
									<td>{t.events}</td>
									<td>{fmt(t.average_ms)}</td>
									<td>{fmt(t.p95_ms)}</td>
									<td>{t.errors}</td>
								</tr>
							))}
						</tbody>
					</table>
					{!report?.types.length && <p>No events in this range.</p>}
				</div>
			</section>
		</main>
	);
}
createRoot(document.getElementById("root")!).render(<App />);
