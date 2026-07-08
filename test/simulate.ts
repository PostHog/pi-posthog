/**
 * Simulated end-to-end test for the pi-posthog extension.
 *
 * Boots a mock PostHog ingestion server on localhost, drives the real
 * extension through a realistic pi session (two LLM calls, one tool call),
 * and asserts on the captured $ai_* events. No network, no pi binary, no
 * API keys required.
 *
 * Run: node test/simulate.ts   (Node ≥ 23.6 — native TypeScript stripping)
 */
import assert from "node:assert/strict";
import http from "node:http";
import type { AddressInfo } from "node:net";
import factory from "../extensions/posthog.ts";

// ---------------------------------------------------------------------------
// Mock PostHog server
// ---------------------------------------------------------------------------

interface CapturedEvent {
	event: string;
	distinct_id: string;
	properties: Record<string, any>;
	timestamp: string;
	uuid: string;
}

let received: CapturedEvent[] = [];

const server = http.createServer((req, res) => {
	const chunks: Buffer[] = [];
	req.on("data", (c) => chunks.push(c));
	req.on("end", () => {
		if (req.url?.startsWith("/batch")) {
			const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
			received.push(...body.batch);
		}
		res.writeHead(200, { "Content-Type": "application/json" });
		res.end('{"status":1}');
	});
});

await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
const port = (server.address() as AddressInfo).port;

// ---------------------------------------------------------------------------
// Fake pi harness
// ---------------------------------------------------------------------------

function makeFakePi() {
	const handlers = new Map<string, Array<(event: any, ctx: any) => Promise<any> | any>>();
	const commands = new Map<string, any>();
	const pi: any = {
		on(event: string, handler: any) {
			if (!handlers.has(event)) handlers.set(event, []);
			handlers.get(event)!.push(handler);
		},
		registerCommand(name: string, options: any) {
			commands.set(name, options);
		},
		getAllTools: () => [{ name: "bash", description: "Run a shell command", parameters: {} }],
		getActiveTools: () => ["bash"],
		getThinkingLevel: () => "high",
		registerTool() {},
		registerShortcut() {},
		registerFlag() {},
		getFlag: () => undefined,
		registerMessageRenderer() {},
		sendMessage() {},
		sendUserMessage() {},
		appendEntry() {},
		setSessionName() {},
		getSessionName: () => undefined,
		setLabel() {},
		exec: async () => ({ stdout: "", stderr: "", code: 0, killed: false }),
		setActiveTools() {},
		getCommands: () => [],
		setModel: async () => true,
		setThinkingLevel() {},
		registerProvider() {},
		unregisterProvider() {},
		events: { on() {}, emit() {} },
	};
	return { pi, handlers, commands };
}

const ctx: any = {
	ui: {
		notify() {},
		setStatus() {},
	},
	hasUI: false,
	mode: "print",
	cwd: process.cwd(),
	sessionManager: { getSessionId: () => "sess-test-123" },
	modelRegistry: {},
	model: { id: "claude-opus-4-5", baseUrl: "https://api.anthropic.com", provider: "anthropic" },
	isIdle: () => true,
	isProjectTrusted: () => true,
	signal: undefined,
	abort() {},
	hasPendingMessages: () => false,
	shutdown() {},
	getContextUsage: () => undefined,
	compact() {},
	getSystemPrompt: () => "You are pi, a coding agent.",
};

async function emit(handlers: Map<string, any[]>, type: string, event: any) {
	for (const handler of handlers.get(type) ?? []) {
		await handler({ type, ...event }, ctx);
	}
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

const userMessage = { role: "user", content: "Please list the files here", timestamp: 1 };

const assistant1 = {
	role: "assistant",
	content: [
		{ type: "thinking", thinking: "secret chain of thought" },
		{ type: "text", text: "Let me check the directory." },
		{ type: "toolCall", id: "tc_1", name: "bash", arguments: { command: "ls -la" } },
	],
	api: "anthropic-messages",
	provider: "anthropic",
	model: "claude-opus-4-5",
	usage: {
		input: 1200,
		output: 80,
		cacheRead: 300,
		cacheWrite: 100,
		totalTokens: 1680,
		cost: { input: 0.0036, output: 0.0012, cacheRead: 0.00009, cacheWrite: 0.000375, total: 0.005265 },
	},
	stopReason: "toolUse",
	timestamp: 2,
};

const toolResultMessage = {
	role: "toolResult",
	toolCallId: "tc_1",
	toolName: "bash",
	content: [{ type: "text", text: "file-a\nfile-b" }],
	isError: false,
	timestamp: 3,
};

const assistant2 = {
	role: "assistant",
	content: [{ type: "text", text: "All done — 2 files found." }],
	api: "anthropic-messages",
	provider: "anthropic",
	model: "claude-opus-4-5",
	usage: {
		input: 1400,
		output: 40,
		cacheRead: 1200,
		cacheWrite: 0,
		totalTokens: 1440,
		cost: { input: 0.0042, output: 0.0006, cacheRead: 0.00036, cacheWrite: 0, total: 0.00516 },
	},
	stopReason: "stop",
	timestamp: 4,
};

// ---------------------------------------------------------------------------
// Run 1: full capture
// ---------------------------------------------------------------------------

process.env.PI_POSTHOG_API_KEY = "phc_test_key";
process.env.PI_POSTHOG_HOST = `http://127.0.0.1:${port}`;
process.env.PI_POSTHOG_DISTINCT_ID = "pi-test-user";
delete process.env.PI_POSTHOG_CAPTURE_CONTENT;
delete process.env.PI_POSTHOG_DISABLED;

{
	const { pi, handlers } = makeFakePi();
	factory(pi);

	await emit(handlers, "session_start", { reason: "startup" });
	await emit(handlers, "before_agent_start", { prompt: "Please list the files here", systemPrompt: "x", systemPromptOptions: {} });
	await emit(handlers, "agent_start", {});

	// turn 0: assistant decides to call a tool
	await emit(handlers, "context", { messages: [userMessage] });
	await emit(handlers, "turn_start", { turnIndex: 0, timestamp: Date.now() });
	await emit(handlers, "after_provider_response", { status: 200, headers: {} });
	await emit(handlers, "message_start", { message: { role: "assistant", content: [] } });
	await sleep(5);
	await emit(handlers, "message_update", { message: assistant1, assistantMessageEvent: { type: "text_start", contentIndex: 0, partial: assistant1 } });
	await emit(handlers, "message_end", { message: assistant1 });
	await emit(handlers, "tool_execution_start", { toolCallId: "tc_1", toolName: "bash", args: { command: "ls -la" } });
	await sleep(5);
	await emit(handlers, "tool_execution_end", {
		toolCallId: "tc_1",
		toolName: "bash",
		result: { content: [{ type: "text", text: "file-a\nfile-b" }], details: {} },
		isError: false,
	});
	await emit(handlers, "turn_end", { turnIndex: 0, message: assistant1, toolResults: [toolResultMessage] });

	// turn 1: final answer
	await emit(handlers, "context", { messages: [userMessage, assistant1, toolResultMessage] });
	await emit(handlers, "turn_start", { turnIndex: 1, timestamp: Date.now() });
	await emit(handlers, "after_provider_response", { status: 200, headers: {} });
	await emit(handlers, "message_start", { message: { role: "assistant", content: [] } });
	await emit(handlers, "message_update", { message: assistant2, assistantMessageEvent: { type: "text_start", contentIndex: 0, partial: assistant2 } });
	await emit(handlers, "message_end", { message: assistant2 });
	await emit(handlers, "turn_end", { turnIndex: 1, message: assistant2, toolResults: [] });

	await emit(handlers, "agent_end", { messages: [userMessage, assistant1, toolResultMessage, assistant2] });
	await emit(handlers, "session_shutdown", { reason: "quit" });
}

// ---- assertions ------------------------------------------------------------

const generations = received.filter((e) => e.event === "$ai_generation");
const spans = received.filter((e) => e.event === "$ai_span");
const traces = received.filter((e) => e.event === "$ai_trace");

assert.equal(generations.length, 2, "expected 2 $ai_generation events");
assert.equal(spans.length, 1, "expected 1 $ai_span event");
assert.equal(traces.length, 1, "expected 1 $ai_trace event");

const [gen1, gen2] = generations;
const span = spans[0];
const trace = traces[0];
const traceId = trace.properties.$ai_trace_id;

// identity + linkage
assert.equal(trace.distinct_id, "pi-test-user");
assert.ok(traceId, "trace id present");
assert.equal(gen1.properties.$ai_trace_id, traceId);
assert.equal(gen2.properties.$ai_trace_id, traceId);
assert.equal(gen1.properties.$ai_parent_id, traceId);
assert.equal(span.properties.$ai_trace_id, traceId);
assert.equal(span.properties.$ai_parent_id, gen1.properties.$ai_span_id, "tool span nests under generation 1");
assert.equal(span.properties.$ai_span_id, "tc_1");
for (const e of [gen1, gen2, span, trace]) {
	assert.equal(e.properties.$ai_session_id, "sess-test-123");
	assert.equal(e.properties.$lib, "pi-posthog");
}

// generation 1: model, tokens, cost passthrough
assert.equal(gen1.properties.$ai_model, "claude-opus-4-5");
assert.equal(gen1.properties.$ai_provider, "anthropic");
assert.equal(gen1.properties.$ai_base_url, "https://api.anthropic.com");
assert.equal(gen1.properties.$ai_input_tokens, 1200);
assert.equal(gen1.properties.$ai_output_tokens, 80);
assert.equal(gen1.properties.$ai_cache_read_input_tokens, 300);
assert.equal(gen1.properties.$ai_cache_creation_input_tokens, 100);
assert.equal(gen1.properties.$ai_cache_reporting_exclusive, true);
assert.equal(gen1.properties.$ai_http_status, 200);
assert.equal(gen1.properties.$ai_stop_reason, "toolUse");
assert.equal(gen1.properties.$ai_span_name, "turn 0");
assert.ok(Math.abs(gen1.properties.$ai_input_cost_usd - 0.004065) < 1e-9, "input cost = input+cacheRead+cacheWrite");
assert.ok(Math.abs(gen1.properties.$ai_output_cost_usd - 0.0012) < 1e-9);
assert.ok(Math.abs(gen1.properties.$ai_total_cost_usd - 0.005265) < 1e-9);
assert.equal(typeof gen1.properties.$ai_latency, "number");
assert.equal(typeof gen1.properties.$ai_time_to_first_token, "number");
assert.ok(gen1.properties.$ai_latency >= gen1.properties.$ai_time_to_first_token);
assert.equal(gen1.properties.$ai_model_parameters.thinking_level, "high");

// content capture
const input1 = gen1.properties.$ai_input;
assert.ok(Array.isArray(input1) && input1.length === 1);
assert.equal(input1[0].role, "user");
assert.match(input1[0].content, /list the files/);
const output1 = gen1.properties.$ai_output_choices[0];
assert.equal(output1.role, "assistant");
assert.match(output1.content, /Let me check/);
assert.ok(!JSON.stringify(output1).includes("secret chain of thought"), "thinking redacted by default");
assert.equal(output1.tool_calls[0].function.name, "bash");
const input2 = gen2.properties.$ai_input;
assert.equal(input2.length, 3);
assert.equal(input2[1].role, "assistant");
assert.equal(input2[2].role, "tool");
assert.match(input2[2].content, /file-a/);

// tools metadata
assert.equal(gen1.properties.$ai_tools[0].function.name, "bash");

// tool span
assert.equal(span.properties.$ai_span_name, "bash");
assert.equal(span.properties.$ai_span_type, "tool");
assert.deepEqual(span.properties.$ai_input_state, { command: "ls -la" });
assert.match(span.properties.$ai_output_state, /file-a/);
assert.equal(typeof span.properties.$ai_latency, "number");
assert.ok(span.properties.$ai_latency > 0);
assert.ok(!("$ai_is_error" in span.properties));

// trace
assert.equal(trace.properties.$ai_span_name, "Please list the files here");
assert.equal(trace.properties.pi_turns, 2);
assert.equal(trace.properties.pi_generations, 2);
assert.equal(trace.properties.pi_tool_calls, 1);
assert.equal(trace.properties.pi_model, "claude-opus-4-5");
assert.match(trace.properties.$ai_output_state[0].content, /All done/);
assert.equal(typeof trace.properties.$ai_latency, "number");

console.log(`✓ run 1 (full capture): ${received.length} events, all assertions passed`);

// ---------------------------------------------------------------------------
// Run 2: content capture disabled
// ---------------------------------------------------------------------------

received = [];
process.env.PI_POSTHOG_CAPTURE_CONTENT = "0";

{
	const { pi, handlers } = makeFakePi();
	factory(pi);
	await emit(handlers, "session_start", { reason: "startup" });
	await emit(handlers, "before_agent_start", { prompt: "secret prompt", systemPrompt: "x", systemPromptOptions: {} });
	await emit(handlers, "agent_start", {});
	await emit(handlers, "context", { messages: [{ role: "user", content: "secret prompt", timestamp: 1 }] });
	await emit(handlers, "turn_start", { turnIndex: 0, timestamp: Date.now() });
	await emit(handlers, "message_start", { message: { role: "assistant", content: [] } });
	await emit(handlers, "message_end", { message: assistant2 });
	await emit(handlers, "agent_end", { messages: [assistant2] });
	await emit(handlers, "session_shutdown", { reason: "quit" });
}

const redactedGen = received.find((e) => e.event === "$ai_generation");
const redactedTrace = received.find((e) => e.event === "$ai_trace");
assert.ok(redactedGen && redactedTrace);
assert.ok(!("$ai_input" in redactedGen.properties), "no $ai_input when content capture is off");
assert.ok(!("$ai_output_choices" in redactedGen.properties));
assert.ok(!("$ai_input_state" in redactedTrace.properties));
assert.ok(!("$ai_output_state" in redactedTrace.properties));
assert.equal(redactedGen.properties.$ai_input_tokens, 1400, "tokens still captured");
assert.ok(!JSON.stringify(received).includes("secret prompt"), "prompt text never leaves the process");

console.log(`✓ run 2 (content capture off): redaction verified`);

server.close();
console.log("ALL TESTS PASSED");
