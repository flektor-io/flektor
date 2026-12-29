import argparse
import http.client
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse


class ResponseLossProxy:
    def __init__(self, upstream: str, bind: str) -> None:
        parsed = urlparse(upstream)
        if parsed.scheme != "http" or parsed.hostname is None or parsed.port is None:
            raise ValueError("upstream must be an http endpoint with an explicit port")
        bind_host, bind_port = bind.rsplit(":", 1)
        self.upstream_host = parsed.hostname
        self.upstream_port = parsed.port
        self.dropped_executions: set[str] = set()
        self.server = ThreadingHTTPServer(
            (bind_host, int(bind_port)), self._handler_type()
        )

    def _handler_type(self) -> type[BaseHTTPRequestHandler]:
        proxy = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:
                body = self._request_body()
                headers = {
                    key: value
                    for key, value in self.headers.items()
                    if key.lower()
                    not in {
                        "host",
                        "connection",
                        "content-length",
                        "transfer-encoding",
                        "accept-encoding",
                    }
                }
                upstream = http.client.HTTPConnection(
                    proxy.upstream_host, proxy.upstream_port, timeout=30
                )
                upstream.request("POST", self.path, body=body, headers=headers)
                response = upstream.getresponse()
                response_body = response.read()
                execution_id = self._execution_id(body)
                should_drop = (
                    response.status == 200
                    and self.path.endswith("/ApplyMigration")
                    and execution_id not in proxy.dropped_executions
                )
                if should_drop:
                    proxy.dropped_executions.add(execution_id)
                    print(
                        f"Dropped first successful Apply response for {execution_id}",
                        flush=True,
                    )
                    upstream.close()
                    self.close_connection = True
                    return
                self.send_response(response.status, response.reason)
                for key, value in response.getheaders():
                    if key.lower() not in {
                        "connection",
                        "content-length",
                        "transfer-encoding",
                        "date",
                        "server",
                    }:
                        self.send_header(
                            key.replace("\r", "").replace("\n", ""),
                            value.replace("\r", "").replace("\n", ""),
                        )
                self.send_header("Content-Length", str(len(response_body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(response_body)
                self.close_connection = True
                upstream.close()

            def _request_body(self) -> bytes:
                if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
                    chunks = bytearray()
                    while True:
                        line = self.rfile.readline().split(b";", 1)[0].strip()
                        size = int(line, 16)
                        if size == 0:
                            while self.rfile.readline() not in (b"\r\n", b"\n", b""):
                                pass
                            return bytes(chunks)
                        chunks.extend(self.rfile.read(size))
                        self.rfile.read(2)
                length = int(self.headers.get("Content-Length", "0"))
                return self.rfile.read(length)

            @staticmethod
            def _execution_id(body: bytes) -> str:
                try:
                    execution = json.loads(body).get("execution", {})
                    return execution.get("executionId", "")
                except (AttributeError, json.JSONDecodeError):
                    return ""

            def log_message(self, format: str, *args: object) -> None:
                return

        return Handler

    def serve(self) -> None:
        print(f"http://127.0.0.1:{self.server.server_port}", flush=True)
        self.server.serve_forever()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Drop the first successful Apply response per execution."
    )
    parser.add_argument("--upstream", required=True)
    parser.add_argument("--bind", default="127.0.0.1:0")
    args = parser.parse_args()
    ResponseLossProxy(args.upstream, args.bind).serve()


if __name__ == "__main__":
    main()
