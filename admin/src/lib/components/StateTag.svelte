<script lang="ts">
	import type { JobState } from '#lib/api.ts';

	let { state }: { state: JobState } = $props();

	const labels: Record<JobState, string> = {
		scheduled: 'Scheduled',
		publishing: 'Publishing',
		published: 'Published',
		failed: 'Failed',
		cancelled: 'Cancelled'
	};
</script>

<span class="tag {state}">{labels[state]}</span>

<style>
	.tag {
		display: inline-flex;
		align-items: center;
		gap: 0.45em;
		font-weight: 600;
		white-space: nowrap;
	}
	.tag::before {
		content: '';
		width: 0.55em;
		height: 0.55em;
		border-radius: 50%;
		background: currentColor;
	}
	.scheduled {
		color: var(--amber);
	}
	.publishing {
		color: var(--wait);
	}
	.published {
		color: var(--go);
	}
	.failed {
		color: var(--stop);
	}
	.cancelled {
		color: var(--muted);
	}
</style>
