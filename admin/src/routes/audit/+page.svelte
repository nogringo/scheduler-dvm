<script lang="ts">
	import { get, type AuditEntry } from '#lib/api.ts';
	import { clock } from '#lib/clock.svelte.ts';
	import { dateTime, npub, shortNpub } from '#lib/format.ts';

	let entries = $state<AuditEntry[]>([]);
	let error = $state('');
	let done = $state(false);

	const actions: Record<string, string> = {
		login: 'Signed in',
		logout: 'Signed out',
		reveal: 'Showed the content of a job',
		cancel: 'Cancelled a job',
		retry: 'Published a failed job again',
		settings: 'Changed settings',
		ban: 'Banned',
		unban: 'Lifted a ban'
	};

	function target(t: string | null): string {
		if (!t) return '';
		return t.startsWith('pubkey:') ? npub(t.slice('pubkey:'.length)) : t;
	}

	async function load(more = false) {
		try {
			const before = more && entries.length ? `&before=${entries[entries.length - 1].id}` : '';
			const data = await get<{ entries: AuditEntry[] }>(`/audit?limit=100${before}`);
			entries = more ? [...entries, ...data.entries] : data.entries;
			done = data.entries.length < 100;
		} catch (e) {
			error = e instanceof Error ? e.message : String(e);
		}
	}
	$effect(() => {
		load();
	});
</script>

<main class="page">
	<div>
		<h1>Audit log</h1>
		<p class="muted">Every admin action, newest first.</p>
	</div>
	{#if error}
		<p class="error" role="alert">{error}</p>
	{/if}
	{#if entries.length === 0}
		<p class="muted">Nothing recorded yet.</p>
	{:else}
		<div class="table-wrap">
			<table>
				<thead><tr><th>When</th><th>Admin</th><th>Action</th><th>On</th><th>Details</th></tr></thead>
				<tbody>
					{#each entries as e (e.id)}
						<tr>
							<td class="num">{dateTime(e.at, clock.now)}</td>
							<td class="muted">{shortNpub(e.admin)}</td>
							<td>{actions[e.action] ?? e.action}</td>
							<td class="target">{target(e.target)}</td>
							<td class="muted">{e.details ?? ''}</td>
						</tr>
					{/each}
				</tbody>
			</table>
		</div>
		{#if !done}<button onclick={() => load(true)}>Load older entries</button>{/if}
	{/if}
</main>

<style>
	.target {
		overflow-wrap: anywhere;
		font-size: var(--step--1);
		max-width: 22rem;
	}
	div:first-child {
		display: grid;
		gap: var(--space-2);
	}
</style>
