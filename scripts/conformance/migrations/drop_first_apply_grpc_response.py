import argparse
from concurrent import futures
from urllib.parse import urlparse

import grpc


class GrpcResponseLossProxy(grpc.GenericRpcHandler):
    def __init__(self, upstream: str) -> None:
        parsed = urlparse(upstream)
        if parsed.scheme != "http" or parsed.hostname is None or parsed.port is None:
            raise ValueError("upstream must be an http endpoint with an explicit port")
        self.channel = grpc.insecure_channel(f"{parsed.hostname}:{parsed.port}")
        self.dropped_apply_response = False

    def service(self, details: grpc.HandlerCallDetails):
        return grpc.unary_unary_rpc_method_handler(
            self._forward(details.method),
            request_deserializer=lambda request: request,
            response_serializer=lambda response: response,
        )

    def _forward(self, method: str):
        def forward(request: bytes, context: grpc.ServicerContext) -> bytes:
            upstream_call = self.channel.unary_unary(
                method,
                request_serializer=lambda value: value,
                response_deserializer=lambda value: value,
            )
            try:
                response = upstream_call(
                    request,
                    timeout=context.time_remaining(),
                    metadata=context.invocation_metadata(),
                )
            except grpc.RpcError as error:
                trailing_metadata = error.trailing_metadata()
                if trailing_metadata:
                    context.set_trailing_metadata(trailing_metadata)
                context.abort(error.code(), error.details() or "upstream gRPC call failed")
            if method.endswith("/ApplyMigration") and not self.dropped_apply_response:
                self.dropped_apply_response = True
                print("Dropped first successful gRPC ApplyMigration response", flush=True)
                context.abort(
                    grpc.StatusCode.UNAVAILABLE,
                    "test proxy dropped the first successful ApplyMigration response",
                )
            return response

        return forward


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Drop the first successful ApplyMigration gRPC response."
    )
    parser.add_argument("--upstream", required=True)
    parser.add_argument("--bind", default="127.0.0.1:0")
    args = parser.parse_args()
    proxy = GrpcResponseLossProxy(args.upstream)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    server.add_generic_rpc_handlers((proxy,))
    port = server.add_insecure_port(args.bind)
    if port == 0:
        raise RuntimeError("could not bind gRPC response-loss proxy")
    server.start()
    print(f"http://127.0.0.1:{port}", flush=True)
    server.wait_for_termination()


if __name__ == "__main__":
    main()
