import adapter from '@sveltejs/adapter-static';
import { sveltekit } from '@sveltejs/kit/vite';
import { defineConfig } from 'vite';

// The DVM serves this build under /admin and answers unknown paths with index.html,
// so asset urls must be absolute.
export default defineConfig({
	plugins: [
		sveltekit({
			adapter: adapter({ pages: 'build', assets: 'build', fallback: 'index.html' }),
			paths: { base: '/admin', relative: false }
		})
	],
	server: {
		// `npm run dev` against a DVM on its default port.
		proxy: { '/api': 'http://127.0.0.1:7777' }
	}
});
