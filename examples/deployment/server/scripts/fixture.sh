# Disposable certificates, identity keys, and caller tokens for the smoke tests. Source this file.
# Needs OpenSSL 3. Every function works in the current directory.

tls() { openssl "$@" 2>openssl.log || { cat openssl.log >&2; exit 1; }; }
encode() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }

# An authority, and certificates for the host names `postgres` and `issuer`.
make_certificates() {
  local name file
  # A minimal configuration, because some OpenSSL installations have none.
  printf '[req]\ndistinguished_name=name\n[name]\n' > openssl.cnf
  OPENSSL_CONF="$({ pwd -W 2>/dev/null || pwd; })/openssl.cnf"
  export OPENSSL_CONF
  tls req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=smoke authority" \
    -addext "basicConstraints=critical,CA:TRUE" -keyout authority.key -out authority.pem
  mkdir -p issuer
  for name in postgres issuer; do
    file=database; [[ "$name" == issuer ]] && file=issuer/issuer
    tls req -newkey rsa:2048 -nodes -subj "/CN=$name" -keyout "$file.key" -out request.csr
    printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth\n' "$name" > request.ext
    tls x509 -req -days 1 -in request.csr -CA authority.pem -CAkey authority.key -CAcreateserial \
      -extfile request.ext -out "$file.pem"
  done
}

# make_identity_key <key ID>: a signing key, and the key set that the identity provider serves.
make_identity_key() {
  tls genpkey -algorithm ED25519 -out signing.key
  printf '{"keys":[{"kty":"OKP","crv":"Ed25519","alg":"EdDSA","use":"sig","kid":"%s","x":"%s"}]}' \
    "$1" "$(openssl pkey -in signing.key -pubout -outform DER | tail -c 32 | encode)" > issuer/jwks.json
}

# make_token <key ID>: prints a token of the caller `orders` for 15 minutes.
make_token() {
  local now
  now="$(date +%s)"
  printf '%s.%s' "$(printf '{"alg":"EdDSA","kid":"%s","typ":"JWT"}' "$1" | encode)" \
    "$(printf '{"iss":"https://issuer","sub":"orders","aud":"flektor.control.v1","iat":%d,"nbf":%d,"exp":%d}' \
      "$now" "$now" "$((now + 900))" | encode)" > unsigned
  printf '%s.%s' "$(cat unsigned)" "$(openssl pkeyutl -sign -rawin -inkey signing.key -in unsigned | encode)"
}
