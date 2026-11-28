<script lang="ts">
	import QRCode from 'qrcode';
	import { loginWithBunker, loginWithExtension, nostrConnect } from '#lib/auth.ts';

	let { onsuccess }: { onsuccess: () => void } = $props();

	let busy = $state(false);
	let error = $state('');
	let bunker = $state('');
	let connect = $state<{ uri: string; qr: string; cancel: () => void } | null>(null);
	let copied = $state(false);
	const hasExtension = typeof window !== 'undefined' && !!window.nostr;

	async function run(task: () => Promise<void>) {
		busy = true;
		error = '';
		try {
			await task();
			onsuccess();
		} catch (e) {
			error = e instanceof Error ? e.message : String(e);
		} finally {
			busy = false;
		}
	}

	async function startConnect() {
		error = '';
		const session = nostrConnect();
		const qr = await QRCode.toString(session.uri, {
			type: 'svg',
			margin: 0,
			color: { dark: '#12233d', light: '#e8eef7' }
		});
		connect = { uri: session.uri, qr, cancel: session.cancel };
		session.wait.then(onsuccess, (e: unknown) => {
			if (connect) error = e instanceof Error ? e.message : String(e);
			connect = null;
		});
	}

	function stopConnect() {
		connect?.cancel();
		connect = null;
	}

	async function copy() {
		if (!connect) return;
		await navigator.clipboard.writeText(connect.uri);
		copied = true;
		setTimeout(() => (copied = false), 2000);
	}
</script>

<main class="login">
	<h1>Sign in</h1>
	<p class="muted">Sign with a key listed in <code>admins</code> in the DVM configuration. One signature opens a session; your signer is not needed afterwards.</p>

	{#if error}
		<p class="error" role="alert">{error}</p>
	{/if}

	<section>
		<h2>Browser extension</h2>
		<button class="primary" disabled={busy || !hasExtension} onclick={() => run(loginWithExtension)}>
			Sign in with the extension
		</button>
		{#if !hasExtension}
			<p class="muted">No NIP-07 extension detected in this browser.</p>
		{/if}
	</section>

	<section>
		<h2>Signer app</h2>
		{#if connect}
			<div class="qr" aria-label="QR code for the nostrconnect link">{@html connect.qr}</div>
			<p class="muted">Scan with your signer app, then approve the request. Waiting for the signer.</p>
			<div class="row">
				<button onclick={copy}>{copied ? 'Link copied' : 'Copy link'}</button>
				<button onclick={stopConnect}>Cancel</button>
			</div>
		{:else}
			<button disabled={busy} onclick={startConnect}>Show a QR code</button>
		{/if}
	</section>

	<section>
		<h2>Bunker address</h2>
		<form
			onsubmit={(e) => {
				e.preventDefault();
				run(() => loginWithBunker(bunker));
			}}
		>
			<label>
				bunker:// address
				<input bind:value={bunker} placeholder="bunker://..." autocomplete="off" spellcheck="false" />
			</label>
			<button type="submit" disabled={busy || !bunker.trim()}>Connect and sign in</button>
		</form>
	</section>
</main>

<style>
	.login {
		max-width: 32rem;
		margin: 0 auto;
		padding: var(--space-7) var(--space-4);
		display: grid;
		gap: var(--space-6);
	}
	section,
	form {
		display: grid;
		gap: var(--space-3);
		justify-items: start;
	}
	form {
		width: 100%;
	}
	form label {
		width: 100%;
	}
	.qr {
		width: 220px;
		padding: var(--space-3);
		background: var(--ink);
		border-radius: var(--radius);
	}
	.qr :global(svg) {
		display: block;
		width: 100%;
		height: auto;
	}
	.row {
		display: flex;
		gap: var(--space-3);
	}
	code {
		color: var(--ink);
	}
</style>
