// The order of the pages, used by the sidebar and by llms.txt.
export const sidebar = [
	{ label: 'Get started', items: ['start/install', 'start/first-app', 'start/test', 'start/deploy'] },
	{
		label: 'Build',
		items: [
			'build/endpoints',
			'build/tables',
			'build/files',
			'build/queues-and-events',
			'build/schedules',
			'build/workflows',
			'build/long-jobs',
			'build/fan-out',
			'build/calling-apps',
			'build/several-apps',
		],
	},
	{
		label: 'Connect',
		items: ['connect/sign-in', 'connect/models', 'connect/mcp', 'connect/email', 'connect/websites', 'connect/sandbox'],
	},
	{
		label: 'Run',
		items: [
			'run/environments',
			'run/aws',
			'run/azure',
			'run/google-cloud',
			'run/cloudflare',
			'run/secrets',
			'run/domains',
			'run/logs-and-metrics',
			'run/backups',
			'run/costs',
			'run/extensions',
		],
	},
	{
		label: 'Look up',
		items: ['look-up/commands', 'look-up/limits', 'look-up/cold-starts', 'look-up/clouds', 'look-up/how-it-works', 'look-up/changelog'],
	},
	{ label: 'Apps', items: ['apps'] },
	{ label: 'For agents', items: ['agents', 'agents/agents-md'] },
];
