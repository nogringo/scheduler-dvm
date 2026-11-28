import { generateSecretKey, getPublicKey, type EventTemplate, type VerifiedEvent } from 'nostr-tools/pure';
import { BunkerSigner, createNostrConnectURI, parseBunkerInput } from 'nostr-tools/nip46';
import { SimplePool } from 'nostr-tools/pool';
import { ApiError } from './api.ts';

/** Relays for the nostrconnect:// handshake. */
export const CONNECT_RELAYS = ['wss://promenade.fiatjaf.com', 'wss://relay.ditto.pub', 'wss://relay.primal.net'];

type Sign = (event: EventTemplate) => Promise<VerifiedEvent>;

/** One NIP-98 signature opens a session: the signer is not needed afterwards. */
async function login(sign: Sign): Promise<void> {
	const url = `${location.origin}/api/admin/login`;
	const event = await sign({
		kind: 27235,
		created_at: Math.floor(Date.now() / 1000),
		tags: [
			['u', url],
			['method', 'POST']
		],
		content: ''
	});
	const response = await fetch(url, {
		method: 'POST',
		headers: { Authorization: `Nostr ${btoa(JSON.stringify(event))}` },
		credentials: 'same-origin'
	});
	if (!response.ok) {
		const data = await response.json().catch(() => null);
		throw new ApiError(response.status, data?.error ?? 'Sign-in failed');
	}
}

export async function loginWithExtension(): Promise<void> {
	const nostr = window.nostr;
	if (!nostr) throw new Error('No Nostr extension found in this browser.');
	await login((event) => nostr.signEvent(event));
}

export async function loginWithBunker(input: string): Promise<void> {
	const pointer = await parseBunkerInput(input.trim());
	if (!pointer) throw new Error('This is not a bunker:// address.');
	const pool = new SimplePool();
	const signer = BunkerSigner.fromBunker(generateSecretKey(), pointer, { pool, onauth: openAuth });
	try {
		await signer.connect();
		await login((event) => signer.signEvent(event));
	} finally {
		await signer.close();
		pool.destroy();
	}
}

/** Some signers ask the user to approve in a web page first. */
function openAuth(url: string) {
	window.open(url, 'signer-auth', 'width=600,height=700');
}

/** For signers that scan a QR code. `wait` resolves once the signer connected and signed. */
export function nostrConnect(): { uri: string; wait: Promise<void>; cancel: () => void } {
	const secretKey = generateSecretKey();
	const secret = Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, '0')).join('');
	const uri = createNostrConnectURI({
		clientPubkey: getPublicKey(secretKey),
		relays: CONNECT_RELAYS,
		secret,
		perms: ['sign_event:27235'],
		name: 'Scheduler DVM admin'
	});
	const pool = new SimplePool();
	const abort = new AbortController();
	const wait = (async () => {
		try {
			const signer = await BunkerSigner.fromURI(secretKey, uri, { pool, onauth: openAuth }, abort.signal);
			try {
				await login((event) => signer.signEvent(event));
			} finally {
				await signer.close();
			}
		} finally {
			pool.destroy();
		}
	})();
	return { uri, wait, cancel: () => abort.abort() };
}
