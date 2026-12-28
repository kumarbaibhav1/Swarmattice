// Preloaded into the crash test's workers. Answers OpenRouter requests locally,
// so the test needs no API key, costs nothing, and always hits the same timing.
import { appendFileSync } from "node:fs";

const realFetch = globalThis.fetch;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const task = (id, type, dependsOn) => ({
  id, type, title: `Task ${id}`, brief: `Do the work for ${id}.`, dependsOn,
});
const PLAN = {
  summary: "Crash test plan.",
  tasks: [
    task("t1", "analyst", []),
    task("t2", "writer", []), // Slow on purpose: this is the one that gets killed.
    task("t3", "analyst", ["t1", "t2"]),
    task("t4", "writer", ["t3"]),
  ],
  synthesisBrief: "Join the parts.",
};

function classify(prompt) {
  if (prompt.includes("You are the Planner")) return "plan";
  const id = prompt.match(/Task "?Task (t\d)/)?.[1] ?? prompt.match(/Task: Task (t\d)/)?.[1];
  if (prompt.includes("You are the Validator")) return `validate:${id}`;
  if (prompt.includes("You are the Synthesizer")) return "synthesize";
  return `execute:${id}`;
}

globalThis.fetch = async (url, init) => {
  const target = String(url?.url ?? url);
  if (!target.startsWith("https://openrouter.ai/")) return realFetch(url, init);
  if (!target.endsWith("/chat/completions")) return Response.json({ data: { is_free_tier: true } });

  const body = JSON.parse(init.body);
  const call = classify(JSON.stringify(body.messages).replaceAll('\\"', '"'));
  appendFileSync(process.env.CRASH_TEST_LOG, `${call}\n`);

  if (!body.stream) {
    const answer = call === "plan" ? PLAN : { score: 9, approved: true, feedback: "Good." };
    return Response.json({
      id: "x", object: "chat.completion", created: 0, model: body.model,
      choices: [{ index: 0, finish_reason: "stop", message: { role: "assistant", content: JSON.stringify(answer) } }],
      usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 },
    });
  }

  const steps = call === "execute:t2" ? 30 : 3;
  const chunk = (delta, finish_reason = null) =>
    `data: ${JSON.stringify({ id: "x", object: "chat.completion.chunk", created: 0, model: body.model, choices: [{ index: 0, delta, finish_reason }] })}\n\n`;
  const encoder = new TextEncoder();
  const stream = new ReadableStream({
    async start(controller) {
      for (let i = 0; i < steps && !init.signal?.aborted; i++) {
        controller.enqueue(encoder.encode(chunk({ role: "assistant", content: `${call} part ${i}. ` })));
        await sleep(200);
      }
      controller.enqueue(encoder.encode(chunk({}, "stop") + "data: [DONE]\n\n"));
      controller.close();
    },
  });
  return new Response(stream, { headers: { "content-type": "text/event-stream" } });
};
