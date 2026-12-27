const assert = require('assert');
const fs = require('fs');
const Module = require('module');
const os = require('os');
const path = require('path');

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cosyncx-status-integration-'));
const file = path.join(root, 'status.json');
const stored = new Map();
const calls = [];
let refresh;
const statusItem = { show() {}, dispose() {} };
const vscode = {
    StatusBarAlignment: {Left: 1},
    window: {createStatusBarItem() { return statusItem; }},
    workspace: {
        getConfiguration() { return {get(key) {
            if (key === 'restoreStatusFile') return file;
            if (key === 'autoReloadAfterRestore') return true;
            return '';
        }}; },
        onDidChangeConfiguration() { return {dispose() {}}; }
    },
    commands: {
        registerCommand(_name, handler) { refresh = handler; return {dispose() {}}; },
        async executeCommand(name) { calls.push(name); }
    }
};
const originalLoad = Module._load;
Module._load = function(request) { return request === 'vscode' ? vscode : originalLoad.apply(this, arguments); };
const extension = require('./extension');
Module._load = originalLoad;
const context = { subscriptions: [], workspaceState: { get(key) { return stored.get(key); }, async update(key, value) { stored.set(key, value); } } };
const waitFor = async predicate => {
    for (let i = 0; i < 100; i++) {
        if (predicate()) return;
        await new Promise(resolve => setTimeout(resolve, 10));
    }
    throw new Error('Timed out waiting for status');
};
(async () => {
    try {
        const event = { id: 'a'.repeat(32), state: 'RESTORED', indexed: true, changed_chats: 1, mock_only: false };
        fs.writeFileSync(file, JSON.stringify({format: 'cosyncx-restore-status-v1', updated_at_ms: Date.now(),
            mock_only: false, state: 'COMPLETE', restore_event: event}), {mode: 0o600});
        extension.activate(context);
        await waitFor(() => calls.length === 1);
        assert.deepStrictEqual(calls, ['workbench.action.reloadWindow']);
        assert.strictEqual(statusItem.text, '$(check) CoSyncX: restored');
        refresh();
        await new Promise(resolve => setTimeout(resolve, 50));
        assert.strictEqual(calls.length, 1);
        fs.writeFileSync(file, JSON.stringify({format: 'cosyncx-restore-status-v1', updated_at_ms: Date.now(),
            mock_only: false, state: 'COMPLETE', restore_event: null}));
        refresh();
        await waitFor(() => statusItem.text === '$(check) CoSyncX: transfer complete');
        assert.strictEqual(calls.length, 1);
        fs.writeFileSync(file, JSON.stringify({format: 'cosyncx-restore-status-v1', updated_at_ms: Date.now(),
            mock_only: false, state: 'COMPLETE', restore_event: event, missing_path_chats: 1,
            missing_path_report: path.join(root, 'missing-paths.json')}));
        refresh();
        await waitFor(() => statusItem.text.includes('check paths'));
        assert.ok(statusItem.tooltip.includes('missing-paths.json'));
        assert.strictEqual(calls.length, 1);
        const later = {...event, id: 'b'.repeat(32)};
        fs.writeFileSync(file, JSON.stringify({format: 'cosyncx-restore-status-v1', updated_at_ms: Date.now(),
            mock_only: false, state: 'PENDING', restore_event: later}));
        refresh();
        await waitFor(() => calls.length === 2);
        assert.strictEqual(statusItem.text, '$(warning) CoSyncX: chats pending');
        assert.ok(statusItem.tooltip.includes('may be out of date'));
        assert.ok(statusItem.tooltip.includes('you can keep working'));
        assert.deepStrictEqual(calls, ['workbench.action.reloadWindow', 'workbench.action.reloadWindow']);
        fs.writeFileSync(file, JSON.stringify({format: 'cosyncx-restore-status-v1', updated_at_ms: Date.now(),
            mock_only: false, state: 'RESTORING', restore_event: later}));
        refresh();
        await waitFor(() => statusItem.text === '$(sync~spin) CoSyncX: syncing chats');
        assert.ok(statusItem.tooltip.includes('may be out of date'));
        assert.strictEqual(calls.length, 2);
        fs.writeFileSync(file, JSON.stringify({format: 'cosyncx-restore-status-v1', updated_at_ms: Date.now(),
            mock_only: false, state: 'CHECKING', restore_event: later}));
        refresh();
        await waitFor(() => statusItem.text === '$(sync~spin) CoSyncX: checking chats');
        assert.strictEqual(calls.length, 2);
        fs.writeFileSync(file, JSON.stringify({format: 'cosyncx-restore-status-v1', updated_at_ms: Date.now(),
            mock_only: false, state: 'SCANNED', workspace_pending: true}));
        refresh();
        await waitFor(() => statusItem.text.includes('local scan complete'));
        assert.ok(statusItem.text.includes('project pending'));
        assert.strictEqual(calls.length, 2);
        fs.writeFileSync(file, JSON.stringify({format: 'cosyncx-restore-status-v1', updated_at_ms: Date.now(),
            mock_only: false, state: 'PENDING', issue_counts: {MISSING_HISTORY: 2, secret: 5}}));
        refresh();
        await waitFor(() => statusItem.text.includes('missing history (2)'));
        assert.ok(!statusItem.tooltip.includes('secret'));
        assert.strictEqual(calls.length, 2);
        fs.writeFileSync(file, JSON.stringify({format: 'cosyncx-restore-status-v1', updated_at_ms: Date.now(),
            mock_only: false, state: 'TRANSFERRING', remaining_files: 4, queued_chats: 2, restore_event: event}));
        refresh();
        await waitFor(() => statusItem.text.includes('files left: 4'));
        assert.ok(statusItem.text.includes('queued: 2'));
        assert.strictEqual(calls.length, 2);
        console.log('Cursor status-to-reload integration: OK');
    } finally {
        for (const item of context.subscriptions) if (item && item.dispose) item.dispose();
        fs.rmSync(root, {recursive: true, force: true});
    }
})().catch(error => { console.error(error); process.exitCode = 1; });
