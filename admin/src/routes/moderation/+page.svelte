<script lang="ts">
	import { api, get, type Ban } from '#lib/api.ts';
	import { clock } from '#lib/clock.svelte.ts';
	import { ago, npub } from '#lib/format.ts';

	type Kind = 'pubkey' | 'event' | 'ip';
	let bans = $state<{ pubkeys: Ban[]; events: Ban[]; ips: Ban[] } | null>(null);
	let error = $state('');
	let kind = $state<Kind>('pubkey');
	let value = $state('');
	let reason = $state('');
	let busy = $state(false);

	const sections: { kind: Kind; key: 'pubkeys' | 'events' | 'ips'; title: string; empty: string }[] = [
		{ kind: 'pubkey', key: 'pubkeys', title: 'Banned pubkeys', empty: 'No banned pubkey.' },
		{ kind: 'event', key: 'events', title: 'Banned requests', empty: 'No banned request.' },
		{ kind: 'ip', key: 'ips', title: 'Blocked IP addresses', empty: 'No blocked address.' }
	];
	const placeholders: Record<Kind, string> = { pubkey: 'npub or hex', event: 'event id (hex)', ip: '203.0.113.7' };

	async function load() {
		try {
			bans = await get('/bans');
		} catch (e) {
			error = e instanceof Error ? e.message : String(e);
		}
	}
	$effect(() => {
		load();
	});

	async function add(e: SubmitEvent) {
		e.preventDefault();
		busy = true;
		error = '';
		try {
			await api('POST', '/bans', { kind, value: value.trim(), reason: reason.trim() || null });
			value = '';
			reason = '';
			await load();
		} catch (err) {
			error = err instanceof Error ? err.message : String(err);
		} finally {
			busy = false;
		}
	}

	async function remove(k: Kind, v: string) {
		try {
			await api('DELETE', `/bans/${k}/${encodeURIComponent(v)}`);
			await load();
		} catch (err) {
			error = err instanceof Error ? err.message : String(err);
		}
	}
</script>

<main class="page">
	<div class="intro">
		<h1>Moderation</h1>
		<p class="muted">
			Banning a pubkey cancels its scheduled jobs and refuses its new requests. Banning a request cancels that job and removes it from the relay. A blocked IP address cannot connect to the relay.
		</p>
	</div>

	{#if error}
		<p class="error" role="alert">{error}</p>
	{/if}

	<form onsubmit={add}>
		<label>
			Ban
			<select bind:value={kind}>
				<option value="pubkey">A pubkey</option>
				<option value="event">A request</option>
				<option value="ip">An IP address</option>
			</select>
		</label>
		<label class="grow">Identifier <input bind:value={value} placeholder={placeholders[kind]} spellcheck="false" required /></label>
		<label class="grow">Reason (optional)<input bind:value={reason} /></label>
		<button class="primary" type="submit" disabled={busy || !value.trim()}>Ban</button>
	</form>

	{#if bans}
		{#each sections as s (s.key)}
			<section>
				<h2>{s.title}</h2>
				{#if bans[s.key].length === 0}
					<p class="muted">{s.empty}</p>
				{:else}
					<table>
						<thead><tr><th>Identifier</th><th>Reason</th><th>Since</th><th></th></tr></thead>
						<tbody>
							{#each bans[s.key] as ban (ban.value)}
								<tr>
									<td class="id">{s.kind === 'pubkey' ? npub(ban.value) : ban.value}</td>
									<td>{ban.reason ?? ''}</td>
									<td class="num">{ago(ban.at, clock.now)}</td>
									<td><button onclick={() => remove(s.kind, ban.value)}>Lift</button></td>
								</tr>
							{/each}
						</tbody>
					</table>
				{/if}
			</section>
		{/each}
	{/if}
</main>

<style>
	.intro {
		display: grid;
		gap: var(--space-2);
	}
	form {
		display: flex;
		flex-wrap: wrap;
		align-items: end;
		gap: var(--space-3);
		padding: var(--space-4);
		background: var(--panel);
		border-radius: var(--radius);
	}
	.grow {
		flex: 1 1 14rem;
	}
	section {
		display: grid;
		gap: var(--space-3);
	}
	.id {
		overflow-wrap: anywhere;
		font-size: var(--step--1);
	}
	td:last-child {
		text-align: right;
	}
</style>
