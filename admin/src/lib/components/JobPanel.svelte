<script lang="ts">
	import { api, get, type Delivery, type Job } from '#lib/api.ts';
	import { clock } from '#lib/clock.svelte.ts';
	import { dateTime, duration, host, kindName, npub, shortId } from '#lib/format.ts';
	import StateTag from './StateTag.svelte';

	let { id, onclose, onchange }: { id: string; onclose: () => void; onchange: () => void } = $props();

	let job = $state<Job | null>(null);
	let deliveries = $state<Delivery[]>([]);
	let content = $state<string | null>(null);
	let error = $state('');
	let busy = $state(false);
	let dialog: HTMLElement;

	async function load() {
		error = '';
		try {
			const data = await get<{ job: Job; deliveries: Delivery[] }>(`/jobs/${id}`);
			job = data.job;
			deliveries = data.deliveries;
		} catch (e) {
			error = e instanceof Error ? e.message : String(e);
		}
	}

	$effect(() => {
		id;
		content = null;
		load();
		dialog?.focus();
	});

	async function act(path: string, confirmText?: string) {
		if (confirmText && !confirm(confirmText)) return;
		busy = true;
		error = '';
		try {
			await api('POST', `/jobs/${id}/${path}`);
			await load();
			onchange();
		} catch (e) {
			error = e instanceof Error ? e.message : String(e);
		} finally {
			busy = false;
		}
	}

	async function reveal() {
		busy = true;
		try {
			const data = await api<{ event: unknown }>('POST', `/jobs/${id}/reveal`);
			content = JSON.stringify(data.event, null, 2);
		} catch (e) {
			error = e instanceof Error ? e.message : String(e);
		} finally {
			busy = false;
		}
	}

	async function banRequester() {
		if (!job || !confirm('Ban this requester? Their scheduled jobs are cancelled and new requests refused.')) return;
		busy = true;
		try {
			await api('POST', '/bans', { kind: 'pubkey', value: job.requester, reason: `from job ${shortId(job.request_id)}` });
			await load();
			onchange();
		} catch (e) {
			error = e instanceof Error ? e.message : String(e);
		} finally {
			busy = false;
		}
	}
</script>

<svelte:window onkeydown={(e) => e.key === 'Escape' && onclose()} />

<div class="scrim" onclick={onclose} aria-hidden="true"></div>
<div class="panel" role="dialog" aria-modal="true" aria-labelledby="job-title" tabindex="-1" bind:this={dialog}>
	<header>
		<h2 id="job-title">Job {shortId(id)}</h2>
		<button onclick={onclose}>Close</button>
	</header>

	{#if error}
		<p class="error" role="alert">{error}</p>
	{/if}

	{#if job}
		<dl>
			<dt>State</dt>
			<dd><StateTag state={job.state} /></dd>
			<dt>Scheduled for</dt>
			<dd class="num">{dateTime(job.schedule_at, clock.now)}</dd>
			{#if job.published_at}
				<dt>Published</dt>
				<dd class="num">{dateTime(job.published_at, clock.now)}, {duration(job.lateness_ms)} late</dd>
			{/if}
			{#if job.last_error}
				<dt>Last error</dt>
				<dd>{job.last_error}</dd>
			{/if}
			<dt>Event</dt>
			<dd>{kindName(job.event_kind)} <span class="muted mono-id">{job.event_id}</span></dd>
			<dt>Signed by</dt>
			<dd class="key">{npub(job.event_author)}</dd>
			<dt>Requested by</dt>
			<dd class="key">{npub(job.requester)}</dd>
			<dt>Received</dt>
			<dd class="num">{dateTime(job.received_at, clock.now)} via {job.source === 'inbox' ? 'the DVM relay' : host(job.source)}</dd>
			<dt>Target relays</dt>
			<dd>
				<ul>
					{#each job.relays as relay (relay)}<li>{relay}</li>{/each}
				</ul>
			</dd>
		</dl>

		<div class="actions">
			{#if job.state === 'scheduled'}
				<button class="danger" disabled={busy} onclick={() => act('cancel', 'Cancel this job? It will not be published.')}>Cancel job</button>
			{/if}
			{#if job.state === 'failed'}
				<button class="primary" disabled={busy} onclick={() => act('retry')}>Publish now</button>
			{/if}
			<button disabled={busy} onclick={banRequester}>Ban requester</button>
		</div>

		<section>
			<h3>Deliveries</h3>
			{#if deliveries.length === 0}
				<p class="muted">Nothing sent yet.</p>
			{:else}
				<table>
					<thead><tr><th>Try</th><th>Relay</th><th>Result</th><th>Time</th></tr></thead>
					<tbody>
						{#each deliveries as d, i (i)}
							<tr>
								<td>{d.attempt}</td>
								<td>{host(d.relay)}</td>
								<td class={d.outcome}>
									{d.outcome}{#if d.message}<span class="muted">, {d.message}</span>{/if}
								</td>
								<td>{duration(d.latency_ms)}</td>
							</tr>
						{/each}
					</tbody>
				</table>
			{/if}
		</section>

		<section>
			<h3>Content</h3>
			{#if content}
				<pre>{content}</pre>
			{:else}
				<p class="muted">Hidden by default. Showing it is recorded in the audit log.</p>
				<button disabled={busy} onclick={reveal}>Show content</button>
			{/if}
		</section>
	{/if}
</div>

<style>
	.scrim {
		position: fixed;
		inset: 0;
		background: rgba(8, 15, 28, 0.6);
	}
	.panel {
		position: fixed;
		top: 0;
		right: 0;
		bottom: 0;
		width: min(36rem, 100vw);
		overflow-y: auto;
		background: var(--panel);
		border-left: 1px solid var(--line);
		padding: var(--space-5);
		display: grid;
		align-content: start;
		gap: var(--space-5);
		animation: enter 160ms ease-out;
	}
	.panel:focus {
		outline: none;
	}
	@keyframes enter {
		from {
			transform: translateX(2rem);
			opacity: 0;
		}
	}
	header {
		display: flex;
		justify-content: space-between;
		align-items: center;
	}
	dl {
		display: grid;
		grid-template-columns: 9rem 1fr;
		gap: var(--space-2) var(--space-4);
		margin: 0;
	}
	dt {
		color: var(--muted);
	}
	dd {
		margin: 0;
		overflow-wrap: anywhere;
	}
	ul {
		margin: 0;
		padding-left: 1.1em;
	}
	.key,
	.mono-id {
		font-size: var(--step--1);
		overflow-wrap: anywhere;
	}
	.actions {
		display: flex;
		flex-wrap: wrap;
		gap: var(--space-3);
	}
	section {
		display: grid;
		gap: var(--space-3);
		justify-items: start;
	}
	h3 {
		font-size: var(--step-0);
	}
	td.accepted {
		color: var(--go);
	}
	td.rejected,
	td.unreachable,
	td.timeout {
		color: var(--stop);
	}
	pre {
		width: 100%;
		margin: 0;
		padding: var(--space-3);
		background: var(--board);
		border-radius: var(--radius);
		overflow-x: auto;
		font-size: var(--step--1);
		white-space: pre-wrap;
		overflow-wrap: anywhere;
	}
</style>
