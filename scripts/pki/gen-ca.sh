#!/usr/bin/env bash
# Generates the production root CA for Obelix mTLS. Run this ONCE, offline
# or in a tightly controlled environment - the resulting ca.key is the trust
# anchor for every service that will ever talk to obelixd, and for obelixd's
# own server certificate.
#
# After running this:
#   - move ca.key to secure storage (secrets vault, HSM, offline encrypted
#     volume) and delete it from this disk once it's safely stored elsewhere
#   - ca.crt is not secret: it goes into obelixd's client_ca_file config and
#     into every client service's trust store for verifying obelixd's server
#     certificate
#
# This is deliberately separate from scripts/dev-certs.sh, which generates a
# throwaway CA for local development and should never be used in production.
#
# Usage: scripts/pki/gen-ca.sh [output-dir] [validity-days]
set -euo pipefail
umask 077 # ca.key must never be group/world-readable, even for the brief window before the explicit chmod below

OUT_DIR="${1:-pki-ca}"
DAYS="${2:-3650}" # 10 years - a long-lived offline root, not meant to be rotated often

mkdir -p "$OUT_DIR"
if [ -f "$OUT_DIR/ca.key" ]; then
  echo "Refusing to overwrite existing CA at $OUT_DIR/ca.key" >&2
  exit 1
fi

openssl genrsa -out "$OUT_DIR/ca.key" 4096
openssl req -x509 -new -nodes -key "$OUT_DIR/ca.key" -sha256 -days "$DAYS" \
  -subj "/CN=obelix-production-ca" -out "$OUT_DIR/ca.crt"
chmod 600 "$OUT_DIR/ca.key"

echo
echo "Root CA created at $OUT_DIR/"
echo "  ca.crt - distribute this (not secret)."
echo "  ca.key - THE secret. Move it to secure storage now; anyone holding it"
echo "           can mint a valid certificate for any namespace, including"
echo "           obelixd's own server identity."
