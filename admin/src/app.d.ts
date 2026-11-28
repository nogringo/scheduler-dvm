import type { EventTemplate, VerifiedEvent } from 'nostr-tools/pure';

declare global {
	interface Window {
		/** NIP-07 browser extension. */
		nostr?: {
			getPublicKey(): Promise<string>;
			signEvent(event: EventTemplate): Promise<VerifiedEvent>;
		};
	}
}

export {};
