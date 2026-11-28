let now = $state(Date.now());
setInterval(() => (now = Date.now()), 1000);

/** The current time in ms, updated every second. */
export const clock = {
	get now() {
		return now;
	}
};
