// One Pi SDK session per turn. Python owns the bounded chat history, shell process group and MCP sessions.
import { createInterface } from 'node:readline';
import { zstdDecompressSync } from 'node:zlib';
import { createAgentSession, createExtensionRuntime, ModelRuntime, SessionManager, SettingsManager } from '@earendil-works/pi-coding-agent';

const input = createInterface({ input: process.stdin })[Symbol.asyncIterator]();
const read = async () => JSON.parse((await input.next()).value);
const send = value => process.stdout.write(JSON.stringify(value) + '\n');
const request = await read();
const { route, id, gateway, question, system } = request;
const [provider, port, path] = {
    codex: ['openai-codex', 8081, '/codex/responses'],
    api: ['openai', 8082, '/responses'],
    compatible: ['compatible', 8083, '/chat/completions'],
}[route];
const baseUrl = `http://${gateway}:${port}`;
let calls = 0;
// Pi compresses Codex requests. The gateway takes plain JSON and adds its own credentials and account headers.
const http = globalThis.fetch;
globalThis.fetch = async (url, options) => {
    if (String(url) !== baseUrl + path || options.method !== 'POST' || ++calls > request.limit) throw Error('Request refused');
    const compressed = new Headers(options.headers).get('content-encoding') === 'zstd';
    let body = compressed ? zstdDecompressSync(options.body) : options.body;
    if (route === 'compatible') {
        const payload = JSON.parse(body);
        if (request.title) payload.max_tokens = 30;
        delete payload.max_completion_tokens;
        for (const message of payload.messages) {
            if (Array.isArray(message.content)) message.content = message.content.map(b => b.text).join('\n');
        }
        body = JSON.stringify(payload);
    }
    return http(url, {
        method: 'POST', redirect: 'error', signal: options.signal,
        headers: { 'Content-Type': 'application/json', Accept: 'text/event-stream' },
        body,
    });
};

const modelRuntime = await ModelRuntime.create({ credentials: { async read() {}, async list() { return []; } }, modelsPath: null, refreshOnCreate: false });
if (route === 'compatible') {
    modelRuntime.registerProvider(provider, {
        baseUrl, api: 'openai-completions', apiKey: 'gateway',
        models: [{ id, name: id, input: ['text'], reasoning: false, contextWindow: 128000, maxTokens: 8192,
            cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
            compat: { supportsStore: false, supportsDeveloperRole: false, supportsUsageInStreaming: false } }],
    });
} else {
    // The Codex transport reads a required account field even with proxy auth. Neither placeholder leaves this process.
    const claim = { 'https://api.openai.com/auth': { chatgpt_account_id: 'gateway' } };
    modelRuntime.registerProvider(provider, { baseUrl, apiKey: route === 'codex' ? `.${btoa(JSON.stringify(claim))}.` : 'gateway' });
}
const model = modelRuntime.getModel(provider, id);
if (!model || model.baseUrl !== baseUrl) throw Error('Model unavailable');

// Keep function definitions at the top level, where the gateway checks them.
model.compat = { ...model.compat, supportsAdditionalTools: false, supportsToolSearch: false, supportsMidConvoEffort: false, supportsMidConvoSystemMessages: false };

function restore(history) {
    const session = SessionManager.inMemory();
    const names = new Map();
    for (const message of history) {
        const { role, content, tool_calls, tool_call_id } = message;
        const timestamp = Date.now();
        if (role === 'user') session.appendMessage({ role, content, timestamp });
        if (role === 'assistant') {
            const blocks = content ? [{ type: 'text', text: content }] : [];
            for (const call of tool_calls ?? []) {
                names.set(call.id, call.function.name);
                blocks.push({ type: 'toolCall', id: call.id, name: call.function.name, arguments: JSON.parse(call.function.arguments) });
            }
            session.appendMessage({ role, content: blocks, timestamp, provider, api: model.api, model: id,
                stopReason: tool_calls ? 'toolUse' : 'stop',
                usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { total: 0 } } });
        }
        if (role === 'tool') session.appendMessage({ role: 'toolResult', timestamp, toolCallId: tool_call_id,
            toolName: names.get(tool_call_id), content: [{ type: 'text', text: content }], isError: false });
    }
    return session;
}

// No project or home discovery, extensions, built-in tools, slash commands, or persistent Pi settings.
const resourceLoader = {
    getExtensions: () => ({ extensions: [], errors: [], runtime: createExtensionRuntime() }),
    getSkills: () => ({ diagnostics: [], skills: [] }), getPrompts: () => ({ diagnostics: [], prompts: [] }),
    getThemes: () => ({ diagnostics: [], themes: [] }), getAgentsFiles: () => ({ agentsFiles: [] }),
    getSystemPrompt: () => system, getSystemPromptSource: () => undefined,
    getAppendSystemPrompt: () => [], getAppendSystemPromptSources: () => [],
    extendResources() {}, async reload() {},
};
const customTools = request.tools.map(({ name, description, parameters }) => ({
    name, label: name, description, parameters, executionMode: 'sequential',
    async execute(callId, args) {
        if (calls >= request.limit) throw Error('Turn limit reached');
        send({ type: 'execute', id: callId, name, args });
        const { text, error } = await read();
        if (error) throw Error(text);
        return { content: [{ type: 'text', text }] };
    },
}));
const { session } = await createAgentSession({
    model, modelRuntime, resourceLoader, sessionManager: restore(request.history),
    tools: customTools.map(t => t.name), customTools, thinkingLevel: 'low',
    settingsManager: SettingsManager.inMemory({ transport: 'sse', cacheWarming: 'off',
        compaction: { enabled: false }, retry: { enabled: false }, httpIdleTimeoutMs: 600000 }),
});
let cost = 0;
let answer;
try {
    session.subscribe(({ type, message }) => {
        if (type !== 'message_end' || !Array.isArray(message.content)) return;
        const text = message.content.filter(b => b.type === 'text').map(b => b.text).join('\n');
        if (message.role === 'assistant') {
            if (message.stopReason === 'error' || message.stopReason === 'aborted') return;
            cost += message.usage.cost.total;
            const tools = message.content.filter(b => b.type === 'toolCall');
            answer = tools.length ? undefined : text;
            if (!request.title) send({ type: 'assistant', text, tools });
        } else if (message.role === 'toolResult') {
            send({ type: 'tool', id: message.toolCallId, text, error: message.isError });
        }
    });
    await session.prompt(question, { expandPromptTemplates: false });
    send({ type: 'result', is_error: answer === undefined, result: answer, num_turns: calls,
        total_cost_usd: route === 'api' && cost > 0 ? cost : null });
} finally {
    session.dispose();
    process.stdin.destroy();
}
