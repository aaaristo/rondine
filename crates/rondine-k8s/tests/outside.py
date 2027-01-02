"""Plays a model server with OpenAI's API and a collector of telemetry, by HTTPS, for tests/apps.rs."""
import http.server, json, ssl


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("content-length", 0)))
        status, kind, answer = 404, "text/plain", b""
        if self.path in ("/v1/logs", "/v1/traces", "/v1/metrics"):
            status = 200
        elif self.path == "/v1/chat/completions" and self.headers.get("authorization") != "Bearer of the model":
            status = 401
        elif self.path == "/v1/chat/completions":
            asked = json.loads(body)
            text = asked["model"] + " says " + asked["messages"][-1]["content"]
            pieces = [{"delta": {"content": w + " "}} for w in text.split()] + [{"delta": {}, "finish_reason": "stop"}]
            lines = [json.dumps({"choices": [{"index": 0, **p}]}) for p in pieces] + ["[DONE]"]
            status, kind, answer = 200, "text/event-stream", "".join(f"data: {l}\n\n" for l in lines).encode()
        self.send_response(status)
        self.send_header("content-type", kind)
        self.send_header("content-length", str(len(answer)))
        self.end_headers()
        self.wfile.write(answer)
        print("answered", self.path, status, flush=True)

    def log_message(self, *args):
        pass


server = http.server.ThreadingHTTPServer(("", 8443), Handler)
tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
tls.load_cert_chain("/tls/cert.pem", "/tls/key.pem")
server.socket = tls.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
server.serve_forever()
