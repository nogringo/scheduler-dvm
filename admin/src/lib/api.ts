export type JobState = 'scheduled' | 'publishing' | 'published' | 'failed' | 'cancelled';

export interface Job {
	request_id: string;
	requester: string;
	job_id: string;
	schedule_at: number;
	event_id: string;
	event_kind: number;
	event_author: string;
	relays: string[];
	source: string;
	state: JobState;
	state_at: number;
	published_at: number | null;
	lateness_ms: number | null;
	last_error: string | null;
	received_at: number;
}

export interface Delivery {
	relay: string;
	attempt: number;
	outcome: 'accepted' | 'rejected' | 'unreachable' | 'timeout';
	message: string | null;
	latency_ms: number | null;
	at: number;
}

export interface IntakeRelay {
	relay: string;
	connected: boolean;
	last_error: string | null;
	cursor: number | null;
}

export interface Overview {
	pubkey: string;
	npub: string;
	/** The address to give a client: the npub and the DVM's own relay. */
	nprofile: string;
	public_url: string;
	version: string;
	uptime_secs: number;
	jobs: Record<JobState, number>;
	/** Finished jobs deleted after the retention period. */
	purged: Record<'published' | 'failed' | 'cancelled', number>;
	next_due: number | null;
	lateness_ms: { count: number; p50: number | null; p95: number | null; max: number | null };
	recent_failures: Job[];
	intake: IntakeRelay[];
	announce_relays: string[];
}

export interface TargetRelay {
	relay: string;
	attempts: number;
	accepted: number;
	rejected: number;
	unreachable: number;
	timeout: number;
	success_rate: number;
	avg_latency_ms: number | null;
	last_at: number;
	last_error: string | null;
}

export interface Ban {
	value: string;
	reason: string | null;
	at: number;
}

export interface AuditEntry {
	id: number;
	at: number;
	admin: string;
	action: string;
	target: string | null;
	details: string | null;
}

export interface Profile {
	name: string;
	about: string;
	picture: string | null;
}

export interface Settings {
	max_horizon_secs: number;
	past_grace_secs: number;
	max_target_relays: number;
	max_pending_jobs: number;
	requests_per_minute: number;
	allow_private_relays: boolean;
	max_lateness_secs: number;
	prewarm_secs: number;
	publish_concurrency: number;
	connect_timeout_ms: number;
	attempt_timeout_ms: number;
	retry_delays_ms: number[];
	idle_connection_secs: number;
	retention_secs: number;
	intake_relays: string[];
	announce_relays: string[];
	intake_margin_secs: number;
	intake_lookback_secs: number;
	negentropy_interval_secs: number;
	announce_interval_secs: number;
	profile: Profile;
}

export class ApiError extends Error {
	constructor(
		public status: number,
		message: string
	) {
		super(message);
	}
}

/** Called on any 401, so the app can return to the sign-in screen. */
let onUnauthorized: () => void = () => {};
export function handleUnauthorized(callback: () => void) {
	onUnauthorized = callback;
}

export async function api<T = unknown>(method: string, path: string, body?: unknown): Promise<T> {
	const headers: Record<string, string> = { 'X-Requested-With': 'scheduler-dvm' };
	if (body !== undefined) headers['Content-Type'] = 'application/json';
	const response = await fetch(`/api/admin${path}`, {
		method,
		headers,
		credentials: 'same-origin',
		body: body === undefined ? undefined : JSON.stringify(body)
	});
	if (response.status === 401 && path !== '/me') onUnauthorized();
	const text = await response.text();
	const data = text ? JSON.parse(text) : null;
	if (!response.ok) throw new ApiError(response.status, data?.error ?? `${response.status} ${response.statusText}`);
	return data as T;
}

export const get = <T>(path: string) => api<T>('GET', path);
