import { npubEncode } from 'nostr-tools/nip19';

const KINDS: Record<number, string> = {
	0: 'Profile',
	1: 'Note',
	3: 'Follow list',
	5: 'Deletion',
	6: 'Repost',
	7: 'Reaction',
	16: 'Repost',
	1059: 'Gift wrap',
	1111: 'Comment',
	9802: 'Highlight',
	30023: 'Article',
	30024: 'Article draft',
	31922: 'Calendar event',
	31923: 'Calendar event'
};

export function kindName(kind: number): string {
	return KINDS[kind] ?? `Kind ${kind}`;
}

const pad = (n: number) => String(n).padStart(2, '0');

export function clockTime(ms: number): string {
	const d = new Date(ms);
	return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

/** "Today", "Tomorrow", or a short date, for a unix time in seconds. */
export function day(secs: number, nowMs: number): string {
	const d = new Date(secs * 1000);
	const today = new Date(nowMs);
	const diff = Math.round((startOfDay(d) - startOfDay(today)) / 86_400_000);
	if (diff === 0) return 'Today';
	if (diff === 1) return 'Tomorrow';
	if (diff === -1) return 'Yesterday';
	const sameYear = d.getFullYear() === today.getFullYear();
	return d.toLocaleDateString(undefined, { weekday: 'short', day: 'numeric', month: 'short', year: sameYear ? undefined : 'numeric' });
}

function startOfDay(d: Date): number {
	return new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime();
}

export function dateTime(secs: number, nowMs: number): string {
	return `${day(secs, nowMs)} ${clockTime(secs * 1000)}`;
}

function span(totalSecs: number): string {
	const s = Math.max(0, Math.round(totalSecs));
	if (s < 60) return `${s} s`;
	const m = Math.floor(s / 60);
	if (m < 60) return s < 600 ? `${m} min ${s % 60} s` : `${m} min`;
	const h = Math.floor(m / 60);
	if (h < 48) return `${h} h ${m % 60} min`;
	return `${Math.floor(h / 24)} days`;
}

export function elapsed(secs: number): string {
	return span(secs);
}

export function countdown(secs: number, nowMs: number): string {
	const left = secs - nowMs / 1000;
	return left <= 0 ? 'now' : `in ${span(left)}`;
}

export function ago(secs: number, nowMs: number): string {
	const past = nowMs / 1000 - secs;
	return past < 5 ? 'just now' : `${span(past)} ago`;
}

export function duration(ms: number | null | undefined): string {
	if (ms === null || ms === undefined) return 'n/a';
	if (Math.abs(ms) < 1000) return `${Math.round(ms)} ms`;
	return `${(ms / 1000).toFixed(1)} s`;
}

export function npub(hex: string): string {
	try {
		return npubEncode(hex);
	} catch {
		return hex;
	}
}

export function shortNpub(hex: string): string {
	const full = npub(hex);
	return `${full.slice(0, 12)}...${full.slice(-4)}`;
}

export function shortId(hex: string): string {
	return `${hex.slice(0, 8)}...${hex.slice(-4)}`;
}

export function host(url: string): string {
	try {
		return new URL(url).host;
	} catch {
		return url;
	}
}

export function percent(rate: number): string {
	return `${(rate * 100).toFixed(rate === 1 || rate === 0 ? 0 : 1)} %`;
}
