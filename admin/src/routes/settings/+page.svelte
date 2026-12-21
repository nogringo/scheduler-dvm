<script lang="ts">
	import { api, get, type Overview, type Settings } from '#lib/api.ts';

	type NumKey = Extract<{ [K in keyof Settings]: Settings[K] extends number ? K : never }[keyof Settings], string>;
	interface Field {
		key: NumKey;
		label: string;
		unit: string;
		/** Stored value = shown value times factor. */
		factor: number;
		hint?: string;
	}

	const groups: { title: string; intro: string; fields: Field[] }[] = [
		{
			title: 'Requests',
			intro: 'What the DVM accepts. A request outside these limits is refused, with the reason.',
			fields: [
				{ key: 'max_horizon_secs', label: 'Furthest scheduling date', unit: 'days ahead', factor: 86400 },
				{ key: 'past_grace_secs', label: 'Accepted delay for a time already passed', unit: 'seconds', factor: 1 },
				{ key: 'max_target_relays', label: 'Target relays per job', unit: 'at most', factor: 1 },
				{ key: 'max_pending_jobs', label: 'Pending jobs per requester', unit: 'at most', factor: 1, hint: '0 removes the limit.' },
				{ key: 'requests_per_minute', label: 'Job requests per requester', unit: 'per minute', factor: 1, hint: 'Requests from other relays over the limit wait instead of being refused. 0 removes the limit.' }
			]
		},
		{
			title: 'Publication',
			intro: 'How events go out when their time comes.',
			fields: [
				{ key: 'max_lateness_secs', label: 'Publish overdue jobs up to', unit: 'minutes late', factor: 60, hint: 'After a downtime. Later jobs fail as missed. 0 publishes them whatever the delay.' },
				{ key: 'prewarm_secs', label: 'Open connections before the time', unit: 'seconds', factor: 1 },
				{ key: 'publish_concurrency', label: 'Jobs published at once', unit: 'jobs', factor: 1, hint: 'Takes effect after a restart.' },
				{ key: 'connect_timeout_ms', label: 'Connection timeout', unit: 'ms', factor: 1 },
				{ key: 'attempt_timeout_ms', label: 'Answer timeout per relay', unit: 'ms', factor: 1 },
				{ key: 'idle_connection_secs', label: 'Close idle connections after', unit: 'seconds', factor: 1 }
			]
		},
		{
			title: 'Listening and announcing',
			intro: 'How the DVM keeps up with the other relays it listens to, and how often it announces itself.',
			fields: [
				{ key: 'intake_margin_secs', label: 'Overlap when resuming a subscription', unit: 'minutes', factor: 60 },
				{ key: 'intake_lookback_secs', label: 'Reconcile with negentropy over', unit: 'days', factor: 86400 },
				{ key: 'negentropy_interval_secs', label: 'Reconcile every', unit: 'minutes', factor: 60 },
				{ key: 'announce_interval_secs', label: 'Announce again every', unit: 'hours', factor: 3600 }
			]
		},
		{
			title: 'Retention',
			intro: 'How long finished jobs stay in the stores. Totals remain on the board.',
			fields: [
				{ key: 'retention_secs', label: 'Keep published, failed and cancelled jobs for', unit: 'days', factor: 86400, hint: 'Then the request, its feedback and its delivery history are deleted. 0 keeps them forever.' }
			]
		}
	];

	let loaded = $state(false);
	let error = $state('');
	let saved = $state('');
	let restart = $state<string[]>([]);
	let busy = $state(false);

	let numbers = $state<Record<string, string>>({});
	/** What was shown on load: an untouched field sends back its exact stored value. */
	let shown: Record<string, { text: string; stored: number }> = {};
	let name = $state('');
	let about = $state('');
	let picture = $state('');
	let ownRelay = $state('');
	let intake = $state('');
	let announce = $state('');
	let retries = $state('');
	let allowPrivate = $state(false);

	const lines = (text: string) => text.split(/\s+/).map((l) => l.trim()).filter(Boolean);

	function fill(s: Settings) {
		for (const group of groups)
			for (const f of group.fields) {
				const text = String(Number((s[f.key] / f.factor).toFixed(2)));
				numbers[f.key] = text;
				shown[f.key] = { text, stored: s[f.key] };
			}
		name = s.profile.name;
		about = s.profile.about;
		picture = s.profile.picture ?? '';
		intake = s.intake_relays.join('\n');
		announce = s.announce_relays.join('\n');
		retries = s.retry_delays_ms.map((ms) => ms / 1000).join(', ');
		allowPrivate = s.allow_private_relays;
		loaded = true;
	}

	$effect(() => {
		Promise.all([get<Settings>('/settings'), get<Overview>('/overview')]).then(
			([settings, overview]) => {
				ownRelay = overview.public_url;
				fill(settings);
			},
			(e: Error) => (error = e.message)
		);
	});

	function collect(): Record<string, unknown> {
		const out: Record<string, unknown> = {};
		for (const group of groups)
			for (const f of group.fields) {
				if (numbers[f.key] === shown[f.key]?.text) {
					out[f.key] = shown[f.key].stored;
					continue;
				}
				const n = Number(numbers[f.key]);
				if (!Number.isFinite(n) || n < 0) throw new Error(`${f.label}: enter a positive number.`);
				out[f.key] = Math.round(n * f.factor);
			}
		const delays = retries.split(',').map((d) => d.trim()).filter(Boolean).map(Number);
		if (delays.some((d) => !Number.isFinite(d) || d < 0)) throw new Error('Retry delays: enter seconds separated by commas.');
		out.retry_delays_ms = delays.map((d) => Math.round(d * 1000));
		out.intake_relays = lines(intake);
		out.announce_relays = lines(announce);
		out.allow_private_relays = allowPrivate;
		out.profile = { name: name.trim(), about: about.trim(), picture: picture.trim() || null };
		return out;
	}

	async function save(e: SubmitEvent) {
		e.preventDefault();
		busy = true;
		error = '';
		saved = '';
		try {
			const result = await api<{ settings: Settings; restart_required: string[] }>('PUT', '/settings', collect());
			fill(result.settings);
			restart = result.restart_required;
			saved = 'Changes saved and applied.';
		} catch (err) {
			error = err instanceof Error ? err.message : String(err);
		} finally {
			busy = false;
		}
	}
</script>

<main class="page">
	<h1>Settings</h1>
	{#if !loaded && !error}
		<p class="muted">Loading the settings.</p>
	{/if}

	{#if loaded}
		<form onsubmit={save}>
			<fieldset>
				<legend>Profile</legend>
				<p class="muted">Shown to clients in the DVM's kind 0, its NIP-89 handler and its NIP-11 document.</p>
				<label>Name <input bind:value={name} maxlength="100" required /></label>
				<label>Description <textarea bind:value={about} rows="3" maxlength="2000"></textarea></label>
				<label>Picture <span class="hint">https url, empty for the built-in one</span><input bind:value={picture} type="url" placeholder="https://" /></label>
			</fieldset>

			<fieldset>
				<legend>Relays</legend>
				<label>
					Relays (NIP-65)
					<span class="hint">Where clients send their requests: the DVM listens to these relays and names them in its kind 10002. Its own is always there:</span>
					<code class="own">{ownRelay}</code>
					<span class="hint">Add others only if you need them, one url per line. They see who uses the DVM and when.</span>
					<textarea bind:value={intake} rows="3" spellcheck="false"></textarea>
				</label>
				<label>
					Relays to announce on
					<span class="hint">One url per line. Where clients discover the DVM.</span>
					<textarea bind:value={announce} rows="3" spellcheck="false"></textarea>
				</label>
				<label class="check">
					<input type="checkbox" bind:checked={allowPrivate} />
					<span>Allow target relays on private network addresses <span class="hint">Off in production: anyone could make the DVM connect inside your network.</span></span>
				</label>
			</fieldset>

			{#each groups as group (group.title)}
				<fieldset>
					<legend>{group.title}</legend>
					<p class="muted">{group.intro}</p>
					<div class="grid">
						{#each group.fields as f (f.key)}
							<label>
								{f.label}
								<span class="with-unit">
									<input bind:value={numbers[f.key]} inputmode="decimal" required />
									<span class="muted">{f.unit}</span>
								</span>
								{#if f.hint}<span class="hint">{f.hint}</span>{/if}
							</label>
						{/each}
						{#if group.title === 'Publication'}
							<label>
								Retry delays
								<span class="with-unit"><input bind:value={retries} /><span class="muted">seconds</span></span>
								<span class="hint">After the first attempt, comma separated. Relays that refused on purpose are not asked again.</span>
							</label>
						{/if}
					</div>
				</fieldset>
			{/each}

			<div class="save">
				<button class="primary" type="submit" disabled={busy}>Save changes</button>
				{#if saved}<span role="status">{saved}</span>{/if}
			</div>
			{#if restart.length}
				<p class="notice">Restart the DVM to apply: {restart.join(', ')}.</p>
			{/if}
		</form>
	{/if}

	{#if error}
		<p class="error" role="alert">{error}</p>
	{/if}
</main>

<style>
	form {
		display: grid;
		gap: var(--space-6);
		max-width: 52rem;
	}
	fieldset {
		border: none;
		border-top: 1px solid var(--line);
		margin: 0;
		padding: var(--space-4) 0 0;
		display: grid;
		gap: var(--space-4);
	}
	legend {
		font-size: var(--step-1);
		font-weight: 700;
		padding: 0;
		float: left;
		width: 100%;
	}
	.grid {
		display: grid;
		grid-template-columns: repeat(auto-fit, minmax(15rem, 1fr));
		gap: var(--space-4) var(--space-5);
	}
	.with-unit {
		display: flex;
		align-items: center;
		gap: var(--space-2);
	}
	.with-unit input {
		max-width: 9rem;
	}
	.with-unit span {
		font-weight: 400;
		white-space: nowrap;
	}
	.own {
		font-weight: 400;
		overflow-wrap: anywhere;
	}
	.check {
		display: flex;
		gap: var(--space-3);
		align-items: start;
		font-weight: 600;
	}
	.check input {
		width: auto;
		margin-top: 0.2em;
	}
	.check .hint {
		display: block;
	}
	.save {
		display: flex;
		align-items: center;
		gap: var(--space-4);
	}
</style>
