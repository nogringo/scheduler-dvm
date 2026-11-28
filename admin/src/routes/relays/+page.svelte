<script lang="ts">
	import { get, type IntakeRelay, type TargetRelay } from '#lib/api.ts';
	import { clock } from '#lib/clock.svelte.ts';
	import { ago, duration, percent } from '#lib/format.ts';

	type Relays = { targets: TargetRelay[]; intake: IntakeRelay[]; announce: string[] };
	let data = $state<Relays | null>(null);
	let error = $state('');

	$effect(() => {
		get<Relays>('/relays').then(
			(d) => (data = d),
			(e: Error) => (error = e.message)
		);
	});
</script>

<main class="page">
	<h1>Relays</h1>
	{#if error}
		<p class="error" role="alert">{error}</p>
	{/if}

	{#if data}
		<section>
			<h2>Publication targets</h2>
			<p class="muted">Relays the scheduled events were sent to over the last 7 days, most used first.</p>
			{#if data.targets.length === 0}
				<p class="muted">No publication yet.</p>
			{:else}
				<div class="table-wrap">
					<table>
						<thead>
							<tr><th>Relay</th><th>Accepted</th><th>Attempts</th><th>Refused</th><th>Unreachable</th><th>Timed out</th><th>Average answer</th><th>Last error</th></tr>
						</thead>
						<tbody>
							{#each data.targets as t (t.relay)}
								<tr>
									<td>{t.relay}</td>
									<td class:good={t.success_rate >= 0.95} class:bad={t.success_rate < 0.5}>{percent(t.success_rate)}</td>
									<td>{t.attempts}</td>
									<td>{t.rejected}</td>
									<td>{t.unreachable}</td>
									<td>{t.timeout}</td>
									<td>{duration(t.avg_latency_ms)}</td>
									<td class="muted">{t.last_error ?? ''}</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			{/if}
		</section>

		<section>
			<h2>Listened to</h2>
			<p class="muted">Public relays where the DVM also picks up requests, in addition to its own relay.</p>
			{#if data.intake.length === 0}
				<p class="muted">None. Add some in Settings.</p>
			{:else}
				<table>
					<thead><tr><th>Relay</th><th>Status</th><th>Caught up to</th></tr></thead>
					<tbody>
						{#each data.intake as r (r.relay)}
							<tr>
								<td>{r.relay}</td>
								<td>
									<span class:good={r.connected} class:bad={!r.connected}>{r.connected ? 'Connected' : 'Disconnected'}</span>
									{#if r.last_error}<div class="muted">{r.last_error}</div>{/if}
								</td>
								<td class="num">{r.cursor ? ago(r.cursor, clock.now) : 'never'}</td>
							</tr>
						{/each}
					</tbody>
				</table>
			{/if}
		</section>

		<section>
			<h2>Announced on</h2>
			<p class="muted">Where the DVM publishes its profile, its relay list and its NIP-89 handler.</p>
			{#if data.announce.length === 0}
				<p class="muted">Nowhere: the DVM is only discoverable through its own relay.</p>
			{:else}
				<ul>
					{#each data.announce as url (url)}<li>{url}</li>{/each}
				</ul>
			{/if}
		</section>
	{/if}
</main>

<style>
	section {
		display: grid;
		gap: var(--space-3);
	}
	.good {
		color: var(--go);
		font-weight: 600;
	}
	.bad {
		color: var(--stop);
		font-weight: 600;
	}
	ul {
		margin: 0;
		padding-left: 1.1em;
	}
</style>
