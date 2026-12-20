<script lang="ts">
	import { resolve } from '$app/paths';
	import { get, type Job, type Overview } from '#lib/api.ts';
	import { clock } from '#lib/clock.svelte.ts';
	import { ago, clockTime, countdown, day, duration, elapsed, host, kindName, shortNpub } from '#lib/format.ts';

	let overview = $state<Overview | null>(null);
	let next = $state<Job[]>([]);
	let error = $state('');
	let copied = $state(false);

	async function copyAddress() {
		if (!overview) return;
		await navigator.clipboard.writeText(overview.nprofile);
		copied = true;
		setTimeout(() => (copied = false), 2000);
	}

	async function load() {
		try {
			const [o, list] = await Promise.all([
				get<Overview>('/overview'),
				get<{ jobs: Job[] }>('/jobs?state=scheduled&order=asc&limit=12')
			]);
			overview = o;
			next = list.jobs;
			error = '';
		} catch (e) {
			error = e instanceof Error ? e.message : String(e);
		}
	}

	$effect(() => {
		load();
		const timer = setInterval(load, 10_000);
		return () => clearInterval(timer);
	});

	const jobLink = (id: string) => `${resolve('/jobs')}?job=${id}`;
	const states = ['scheduled', 'publishing', 'published', 'failed', 'cancelled'] as const;
	const purged = $derived(overview ? overview.purged.published + overview.purged.failed + overview.purged.cancelled : 0);
</script>

<main class="page">
	{#if error}
		<p class="error" role="alert">{error}</p>
	{/if}

	<section class="departures" aria-labelledby="next-title">
		<div class="head">
			<h1 id="next-title">Next publications</h1>
			{#if overview}
				<p class="punctuality">
					{#if overview.lateness_ms.count > 0}
						Published within <strong class="num">{duration(overview.lateness_ms.p95)}</strong> of the scheduled time for 95 % of the
						<span class="num">{overview.lateness_ms.count}</span> events of the last 24 hours. Median <span class="num">{duration(overview.lateness_ms.p50)}</span>, worst <span class="num">{duration(overview.lateness_ms.max)}</span>.
					{:else}
						No event published in the last 24 hours.
					{/if}
				</p>
			{/if}
		</div>

		{#if next.length === 0}
			<p class="empty">Nothing scheduled. Jobs appear here as soon as a client sends a kind 5905 request to this DVM.</p>
		{:else}
			<div class="table-wrap">
				<table class="board">
					<thead>
						<tr><th>Time</th><th>Due</th><th>Event</th><th>To</th><th>Requested by</th></tr>
					</thead>
					<tbody>
						{#each next as job (job.request_id)}
							<tr>
								<td class="time num">
									<a href={jobLink(job.request_id)}>{clockTime(job.schedule_at * 1000)}</a>
									{#if day(job.schedule_at, clock.now) !== 'Today'}<span class="day">{day(job.schedule_at, clock.now)}</span>{/if}
								</td>
								<td class="due num">{countdown(job.schedule_at, clock.now)}</td>
								<td>{kindName(job.event_kind)}</td>
								<td>{host(job.relays[0])}{#if job.relays.length > 1}{' '}<span class="muted">and {job.relays.length - 1} more</span>{/if}</td>
								<td class="muted">{shortNpub(job.requester)}</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
		{/if}
	</section>

	{#if overview}
		<div class="facts">
			<section>
				<h2>Jobs</h2>
				<dl class="counts">
					{#each states as s (s)}
						<dt>{s[0].toUpperCase() + s.slice(1)}</dt>
						<dd class="num"><a href={`${resolve('/jobs')}?state=${s}`}>{overview.jobs[s]}</a></dd>
					{/each}
				</dl>
				{#if overview && purged > 0}
					<p class="muted">
						Plus <span class="num">{purged}</span> finished jobs purged after the retention period:
						<span class="num">{overview.purged.published}</span> published, <span class="num">{overview.purged.failed}</span> failed,
						<span class="num">{overview.purged.cancelled}</span> cancelled.
					</p>
				{/if}
			</section>

			<section>
				<h2>Recent failures</h2>
				{#if overview.recent_failures.length === 0}
					<p class="muted">No failed job.</p>
				{:else}
					<ul class="failures">
						{#each overview.recent_failures as job (job.request_id)}
							<li>
								<a href={jobLink(job.request_id)}>{kindName(job.event_kind)}, {ago(job.state_at, clock.now)}</a>
								<span class="muted">{job.last_error}</span>
							</li>
						{/each}
					</ul>
				{/if}
			</section>

			<section>
				<h2>Listening on</h2>
				{#if overview.intake.length === 0}
					<p class="muted">Only the DVM's own relay. Add public relays in Settings.</p>
				{:else}
					<ul class="intake">
						{#each overview.intake as relay (relay.relay)}
							<li>
								<span class:ok={relay.connected} class:down={!relay.connected}>{relay.connected ? 'Connected' : 'Disconnected'}</span>
								{host(relay.relay)}
								{#if !relay.connected && relay.last_error}<span class="muted">{relay.last_error}</span>{/if}
							</li>
						{/each}
					</ul>
				{/if}
				<p class="muted small">Running for {elapsed(overview.uptime_secs)}, version {overview.version}</p>
			</section>

			<section>
				<h2>Address</h2>
				<p class="muted">Paste it in a client to use this DVM, announced or not.</p>
				<code class="address">{overview.nprofile}</code>
				<button onclick={copyAddress}>{copied ? 'Address copied' : 'Copy the address'}</button>
			</section>
		</div>
	{/if}
</main>

<style>
	.departures {
		display: grid;
		gap: var(--space-5);
	}
	.head {
		display: grid;
		gap: var(--space-2);
	}
	.punctuality {
		color: var(--muted);
	}
	.punctuality strong {
		color: var(--ink);
	}
	.punctuality .num {
		white-space: nowrap;
	}
	.empty {
		padding: var(--space-6) 0;
		color: var(--muted);
	}
	.board th {
		border-bottom: 2px solid var(--line);
	}
	.board td {
		vertical-align: middle;
		padding: var(--space-3);
	}
	.board .time {
		font-size: var(--step-4);
		font-weight: 800;
		line-height: 1;
		white-space: nowrap;
	}
	.board .time a {
		color: var(--amber);
		text-decoration: none;
	}
	.board .time a:hover {
		text-decoration: underline;
	}
	.board .day {
		display: block;
		font-size: var(--step--1);
		font-weight: 600;
		color: var(--muted);
		margin-top: var(--space-1);
	}
	.board .due {
		font-size: var(--step-1);
		white-space: nowrap;
	}
	@media (max-width: 640px) {
		.board .time {
			font-size: var(--step-3);
		}
		.board .due {
			font-size: var(--step-0);
		}
	}
	.facts {
		display: grid;
		grid-template-columns: repeat(auto-fit, minmax(16rem, 1fr));
		gap: var(--space-6);
		border-top: 1px solid var(--line);
		padding-top: var(--space-5);
	}
	.facts section {
		display: grid;
		gap: var(--space-3);
		align-content: start;
	}
	.counts {
		display: grid;
		grid-template-columns: 1fr auto;
		gap: var(--space-1) var(--space-4);
		margin: 0;
	}
	.counts dd {
		margin: 0;
		text-align: right;
		font-weight: 700;
	}
	ul {
		list-style: none;
		margin: 0;
		padding: 0;
		display: grid;
		gap: var(--space-3);
	}
	.failures li,
	.intake li {
		display: grid;
		gap: var(--space-1);
	}
	.ok {
		color: var(--go);
		font-weight: 600;
	}
	.down {
		color: var(--stop);
		font-weight: 600;
	}
	.small,
	.address {
		font-size: var(--step--1);
	}
	.address {
		overflow-wrap: anywhere;
	}
	.facts button {
		justify-self: start;
	}
</style>
