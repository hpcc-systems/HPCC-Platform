const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { mkdtempSync, readFileSync, rmSync, writeFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { test } = require('node:test');

const workflow = readFileSync(`${__dirname}/../workflows/pr-upmerge.yml`, 'utf8');
const script = workflow.split('        run: |\n')[1].split('\n\n  upmerge:')[0]
    .split('\n').map(line => line.replace(/^ {10}/, '')).join('\n');
const policy = {
    schema_version: 1,
    paused: false,
    upmerge_order: ['candidate-10.2.x', 'candidate-10.4.x', 'master'],
    repositories: [{
        id: 'platform',
        source: 'risk-hsy/hpcc-platform',
        upmerge_enabled: true,
    }],
};

function select(branch, settings = policy, repository = 'risk-hsy/HPCC-Platform') {
    const directory = mkdtempSync(join(tmpdir(), 'hpcc-pr-upmerge-'));
    const output = join(directory, 'output');
    try {
        writeFileSync(join(directory, 'branch-policy.json'), JSON.stringify(settings));
        execFileSync('bash', ['-c', script], {
            cwd: directory,
            encoding: 'utf8',
            stdio: ['ignore', 'pipe', 'pipe'],
            env: {
                ...process.env,
                BASE_BRANCH: branch,
                GITHUB_REPOSITORY: repository,
                GITHUB_OUTPUT: output,
                GITHUB_STEP_SUMMARY: join(directory, 'summary'),
            },
        });
        return readFileSync(output, 'utf8').trim();
    } finally {
        rmSync(directory, { recursive: true, force: true });
    }
}

test('selects every managed candidate branch, including mixed-case repository slugs', () => {
    assert.equal(select('candidate-10.2.x'), 'upmerge=true');
    assert.equal(select('candidate-10.4.x'), 'upmerge=true');
});

test('ignores unconfigured candidates, point releases, and the terminal branch', () => {
    for (const branch of ['candidate-9.14.x', 'candidate-10.2.86', 'master']) {
        assert.equal(select(branch), 'upmerge=false');
    }
});

test('requires an enabled platform repository matching the event repository', () => {
    const disabled = structuredClone(policy);
    disabled.repositories[0].upmerge_enabled = false;
    assert.equal(select('candidate-10.2.x', disabled), 'upmerge=false');
    assert.equal(select('candidate-10.2.x', policy, 'other/HPCC-Platform'), 'upmerge=false');
    const missing = { ...policy, repositories: [] };
    assert.equal(select('candidate-10.2.x', missing), 'upmerge=false');
});

test('leaves pause handling to the operation and fails explicitly on malformed policy', () => {
    assert.equal(select('candidate-10.2.x', { ...policy, paused: true }), 'upmerge=true');
    assert.throws(() => select('candidate-10.2.x', { ...policy, schema_version: 2 }));
    assert.throws(() => select('candidate-10.2.x', { ...policy, upmerge_order: 'candidate-10.2.x' }));
});
