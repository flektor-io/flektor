"""Serve the key set of the smoke tests over HTTPS from the current directory."""

import http.server
import ssl

server = http.server.ThreadingHTTPServer(("", 8443), http.server.SimpleHTTPRequestHandler)
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.minimum_version = ssl.TLSVersion.TLSv1_2
context.load_cert_chain("issuer.pem", "issuer.key")
server.socket = context.wrap_socket(server.socket, server_side=True)
server.serve_forever()
