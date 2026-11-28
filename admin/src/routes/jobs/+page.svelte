<script lang="ts">
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import { get, type Job, type JobState } from '#lib/api.ts';
	import { clock } from '#lib/clock.svelte.ts';
	import JobPanel from '#lib/components/JobPanel.svelte';
	import StateTag from '#lib/components/StateTag.svelte';
	import { dateTime, duration, host, kindName, shortNpub } from '#lib/format.ts';

	const filters: { value: JobState | ''; label: string }[] = [
		{ value: 'scheduled', label: 'Scheduled' },
		{ value: 'published', label: 'Published' },
		{ value: 'failed', label: 'Failed' },
		{ value: 'cancelled', label: 'Cancelled' },
		{ value: '', label: 'All' }
	];

	let jobs = $state<Job[]>([]);
	let next = $state<string | null>(null);
	let error = $state('');
	let loading = $state(false);
	let requester = $state(page.url.searchParams.get('requester') ?? '');
	let kind = $state(page.url.searchParams.get('kind') ?? '');

	const filter = $derived.by(() => {
		const raw = page.url.searchParams.get('state') ?? 'scheduled';
		return (raw === 'all' ? '' : raw) as JobState | '';
	});
	const selected = $derived(page.url.searchParams.get('job'));

	function query(after?: string) {
		const p = new URLSearchParams();
		if (filter) p.set('state', filter);
		if (filter === 'scheduled') p.set('order', 'asc');
		if (requester.trim()) p.set('requester', requester.trim());
		if (kind.trim()) p.set('kind', kind.trim());
		if (after) p.set('after', after);
		p.set('limit', '50');
		return `/jobs?${p}`;
	}

	async function load(more = false) {
		loading = true;
		error = '';
		try {
			const data = await get<{ jobs: Job[]; next: string | null }>(query(more ? (next ?? undefined) : undefined));
			jobs = more ? [...jobs, ...data.jobs] : data.jobs;
			next = data.next;
		} catch (e) {
			error = e instanceof Error ? e.message : String(e);
		} finally {
			loading = false;
		}
	}

	$effect(() => {
		filter;
		load();
	});

	function setParam(name: string, value: string | null) {
		const url = new URL(page.url.href);
		if (value) url.searchParams.set(name, value);
		else url.searchParams.delete(name);
		goto(url, { replaceState: true, reset: false });
	}
</script>

<main class="page">
	<div class="head">
		<h1>Jobs</h1>
		<div class="filters" role="group" aria-label="State">
			{#each filters as f (f.value)}
				<button aria-pressed={filter === f.value} onclick={() => setParam('state', f.value || 'all')}>{f.label}</button>
			{/each}
		</div>
		<form
			class="search"
			onsubmit={(e) => {
				e.preventDefault();
				load();
			}}
		>
			<label>Requester <input bind:value={requester} placeholder="npub or hex" spellcheck="false" /></label>
			<label>Event kind <input bind:value={kind} inputmode="numeric" placeholder="1" /></label>
			<button type="submit">Filter</button>
		</form>
	</div>

	{#if error}
		<p class="error" role="alert">{error}</p>
	{/if}

	{#if jobs.length === 0 && !loading}
		<p class="muted">No job matches these filters.</p>
	{:else}
		<div class="table-wrap">
			<table>
				<thead>
					<tr><th>Scheduled for</th><th>State</th><th>Event</th><th>Requested by</th><th>To</th><th>Received via</th><th>Lateness</th></tr>
				</thead>
				<tbody>
					{#each jobs as job (job.request_id)}
						<tr class:selected={selected === job.request_id}>
							<td class="num"><a href={`?${new URLSearchParams({ ...Object.fromEntries(page.url.searchParams), job: job.request_id })}`}>{dateTime(job.schedule_at, clock.now)}</a></td>
							<td><StateTag state={job.state} /></td>
							<td>{kindName(job.event_kind)}</td>
							<td class="muted">{shortNpub(job.requester)}</td>
							<td>{job.relays.length} relay{job.relays.length === 1 ? '' : 's'}</td>
							<td class="muted">{job.source === 'inbox' ? 'DVM relay' : host(job.source)}</td>
							<td class="num">{job.lateness_ms === null ? '' : duration(job.lateness_ms)}</td>
						</tr>
					{/each}
				</tbody>
			</table>
		</div>
		{#if next}
			<button disabled={loading} onclick={() => load(true)}>Load more</button>
		{/if}
	{/if}
</main>

{#if selected}
	<JobPanel id={selected} onclose={() => setParam('job', null)} onchange={() => load()} />
{/if}

<style>
	.head {
		display: grid;
		gap: var(--space-4);
	}
	.filters {
		display: flex;
		flex-wrap: wrap;
		gap: var(--space-2);
	}
	.filters button[aria-pressed='true'] {
		background: var(--ink);
		color: var(--board);
		border-color: var(--ink);
	}
	.search {
		display: flex;
		flex-wrap: wrap;
		align-items: end;
		gap: var(--space-3);
	}
	.search label:first-child {
		flex: 1 1 18rem;
	}
	.search label:nth-child(2) {
		width: 8rem;
	}
	tr.selected td {
		background: var(--panel);
	}
	td a {
		color: var(--ink);
	}
</style>
