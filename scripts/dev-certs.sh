#!/usr/bin/env bash
# Generates a local dev CA, a server certificate, and one client certificate
# per namespace, for exercising Obelix's mTLS locally without any real PKI.
# Not for production use - see design.md §8.1.
set -euo pipefail

CERT_DIR="${CERT_DIR:-certs}"
DAYS="${DAYS:-825}"
NAMESPACES=("$@")
if [ ${#NAMESPACES[@]} -eq 0 ]; then
  NAMESPACES=(fileshare streaming discordbot)
fi

mkdir -p "$CERT_DIR/clients"

if [ ! -f "$CERT_DIR/ca.key" ]; then
  echo "Generating dev CA..."
  openssl genrsa -out "$CERT_DIR/ca.key" 4096
  openssl req -x509 -new -nodes -key "$CERT_DIR/ca.key" -sha256 -days "$DAYS" \
    -subj "/CN=obelix-dev-ca" -out "$CERT_DIR/ca.crt"
else
  echo "Reusing existing dev CA at $CERT_DIR/ca.crt"
fi

if [ ! -f "$CERT_DIR/server.key" ]; then
  echo "Generating server certificate..."
  openssl genrsa -out "$CERT_DIR/server.key" 4096
  openssl req -new -key "$CERT_DIR/server.key" -subj "/CN=obelix-server" -out "$CERT_DIR/server.csr"
  # "obelixd" covers the documented same-Docker-network pattern (a client
  # service joins obelix-net and connects to "https://obelixd:8443" - see
  # PRODUCTION.md's "Connecting client services" section) - without it, any real TLS client
  # (curl -k skips this check, which is why testing with plain curl alone
  # can miss it) fails hostname verification connecting through that name.
  cat > "$CERT_DIR/server.ext" <<EOF
subjectAltName = DNS:localhost,DNS:obelixd,IP:127.0.0.1
extendedKeyUsage = serverAuth
EOF
  openssl x509 -req -in "$CERT_DIR/server.csr" -CA "$CERT_DIR/ca.crt" -CAkey "$CERT_DIR/ca.key" \
    -CAcreateserial -out "$CERT_DIR/server.crt" -days "$DAYS" -sha256 -extfile "$CERT_DIR/server.ext"
  rm -f "$CERT_DIR/server.csr" "$CERT_DIR/server.ext"
else
  echo "Reusing existing server certificate at $CERT_DIR/server.crt"
fi

for ns in "${NAMESPACES[@]}"; do
  key="$CERT_DIR/clients/$ns.key"
  crt="$CERT_DIR/clients/$ns.crt"
  if [ -f "$key" ]; then
    echo "Reusing existing client certificate for namespace '$ns'"
    continue
  fi
  echo "Generating client certificate for namespace '$ns'..."
  openssl genrsa -out "$key" 4096
  openssl req -new -key "$key" -subj "/CN=$ns" -out "$CERT_DIR/clients/$ns.csr"
  cat > "$CERT_DIR/clients/$ns.ext" <<EOF
extendedKeyUsage = clientAuth
EOF
  openssl x509 -req -in "$CERT_DIR/clients/$ns.csr" -CA "$CERT_DIR/ca.crt" -CAkey "$CERT_DIR/ca.key" \
    -CAcreateserial -out "$crt" -days "$DAYS" -sha256 -extfile "$CERT_DIR/clients/$ns.ext"
  rm -f "$CERT_DIR/clients/$ns.csr" "$CERT_DIR/clients/$ns.ext"
done

echo
echo "Done. Server cert: $CERT_DIR/server.crt, CA: $CERT_DIR/ca.crt"
echo "Client certs (namespace -> CN) in $CERT_DIR/clients/:"
for ns in "${NAMESPACES[@]}"; do
  echo "  - $ns: $CERT_DIR/clients/$ns.crt / $ns.key"
done
