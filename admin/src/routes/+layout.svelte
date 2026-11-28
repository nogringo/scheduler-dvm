<script lang="ts">
	import '@fontsource-variable/overpass';
	import '../app.css';
	import { resolve } from '$app/paths';
	import { page } from '$app/state';
	import { api, get, handleUnauthorized } from '#lib/api.ts';
	import Login from '#lib/components/Login.svelte';
	import { clock } from '#lib/clock.svelte.ts';
	import { clockTime } from '#lib/format.ts';

	let { children } = $props();

	let me = $state<{ pubkey: string; npub: string } | null | undefined>(undefined);
	handleUnauthorized(() => (me = null));

	async function check() {
		try {
			me = await get('/me');
		} catch {
			me = null;
		}
	}
	check();

	async function signOut() {
		await api('POST', '/logout').catch(() => {});
		me = null;
	}

	const nav = [
		{ href: resolve('/'), label: 'Board' },
		{ href: resolve('/jobs'), label: 'Jobs' },
		{ href: resolve('/relays'), label: 'Relays' },
		{ href: resolve('/moderation'), label: 'Moderation' },
		{ href: resolve('/settings'), label: 'Settings' },
		{ href: resolve('/audit'), label: 'Audit log' }
	];
	const zone = Intl.DateTimeFormat().resolvedOptions().timeZone;
</script>

{#if me === null}
	<Login onsuccess={check} />
{:else if me}
	<header class="bar">
		<a class="name" href={resolve('/')}>Scheduler DVM</a>
		<nav aria-label="Sections">
			{#each nav as item (item.href)}
				<a href={item.href} aria-current={page.url.pathname === item.href ? 'page' : undefined}>{item.label}</a>
			{/each}
		</nav>
		<div class="end">
			<time class="clock num" title={zone}>{clockTime(clock.now)}</time>
			<button onclick={signOut}>Sign out</button>
		</div>
	</header>
	{@render children()}
{/if}

<style>
	.bar {
		display: flex;
		align-items: center;
		gap: var(--space-5);
		padding: var(--space-3) var(--space-6);
		border-bottom: 1px solid var(--line);
		flex-wrap: wrap;
	}
	.name {
		color: var(--ink);
		font-weight: 800;
		text-decoration: none;
		font-size: var(--step-1);
	}
	nav {
		display: flex;
		gap: var(--space-1);
		flex-wrap: wrap;
	}
	nav a {
		color: var(--muted);
		text-decoration: none;
		padding: var(--space-2) var(--space-3);
		border-radius: var(--radius);
		font-weight: 600;
	}
	nav a:hover {
		color: var(--ink);
	}
	nav a[aria-current='page'] {
		color: var(--ink);
		background: var(--panel);
	}
	.end {
		margin-left: auto;
		display: flex;
		align-items: center;
		gap: var(--space-4);
	}
	.clock {
		color: var(--amber);
		font-size: var(--step-1);
		font-weight: 700;
	}
	@media (max-width: 640px) {
		.bar {
			padding: var(--space-3) var(--space-4);
		}
	}
</style>
