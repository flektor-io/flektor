# Kafka authentication test certificates

These PEM files and the PKCS#12 keystore are test-only fixtures for the loopback SASL/TLS
conformance test. The private key is intentionally checked in for that local test broker and must
not be used outside the test. The certificate is valid for `127.0.0.1` and chains to the included
test CA. `server-keystore.p12` contains the matching server certificate and key; its
`flektor-test-only` password is part of the fixture.
