#!/usr/bin/env python3
"""Deterministic local stand-in for the Ollama endpoints the engine uses.

For pilot smoke runs and schema inspection only: responses are canned, timings
are synthetic, and nothing here says anything about real model performance.
Classification picks the first allowed topic; every other request gets fixed prose.
"""

import argparse
import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def classification(prompt):
    _, _, source = prompt.partition("\nSOURCE_JSON:\n")
    data = json.loads(source)
    return json.dumps({"document_id": data["document"]["id"], "topic_id": data["topics"][0]["id"]})


class Handler(BaseHTTPRequestHandler):
    delay = 0.0

    def log_message(self, *_):
        pass

    def reply(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        responses = {
            "/api/version": {"version": "fake-0"},
            "/api/tags": {"models": [{"name": "fake:latest", "model": "fake:latest", "digest": "fake-digest"}]},
            "/api/ps": {"models": []},
        }
        if self.path in responses:
            self.reply(200, responses[self.path])
        else:
            self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/api/generate":
            self.reply(404, {"error": "not found"})
            return
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        prompt = request["prompt"]
        answer = classification(prompt) if request.get("format") else "Deterministic fake summary."
        time.sleep(self.delay)
        prompt_tokens = max(1, len(prompt) // 4)
        output_tokens = max(1, len(answer) // 4)
        self.reply(200, {
            "response": answer, "done": True, "done_reason": "stop",
            "total_duration": int(self.delay * 1e9) + 1000, "load_duration": 0,
            "prompt_eval_count": prompt_tokens, "prompt_eval_duration": prompt_tokens * 1000,
            "eval_count": output_tokens, "eval_duration": output_tokens * 10000,
        })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=11435)
    parser.add_argument("--delay-ms", type=float, default=5.0, help="synthetic latency per generate call")
    args = parser.parse_args()
    Handler.delay = args.delay_ms / 1000
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    print(f"Fake Ollama on http://127.0.0.1:{server.server_port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
