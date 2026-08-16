#!/usr/bin/env bash
# Issues one certificate (server or client) signed by a CA produced by
# gen-ca.sh. The CA's private key only needs to touch disk for this one
# invocation - keep it in secure storage otherwise, and prefer running this
# from wherever that storage lives rather than copying the key onto a
# general-purpose machine.
#
# Usage:
#   scripts/pki/issue-cert.sh --ca-dir <dir> --cn <name> --usage server|client \
#     [--san dns:host1,dns:host2,ip:1.2.3.4] [--days 397] [--out-dir <dir>]
#
# Examples:
#   # obelixd's own server certificate (SANs must cover every DNS name/IP
#   # clients will actually connect through - a Docker network alias, a
#   # private hostname, an IP, or several):
#   scripts/pki/issue-cert.sh --ca-dir ./pki-ca --cn obelixd --usage server \
#     --san "DNS:obelixd,DNS:obelix.internal.example" --out-dir ./out
#   # obelixd's config looks for fixed filenames (server.crt/server.key),
#   # not <cn>.crt/<cn>.key - rename/copy after issuing:
#   #   cp out/obelixd.crt out/server.crt && cp out/obelixd.key out/server.key
#
#   # a client service's identity - CN becomes its namespace in Obelix:
#   scripts/pki/issue-cert.sh --ca-dir ./pki-ca --cn fileshare --usage client --out-dir ./out
set -euo pipefail
umask 077 # the issued private key must never be group/world-readable, even for the brief window before the explicit chmod below

CA_DIR=""
CN=""
USAGE=""
SANS=""
DAYS=397 # ~13 months: under common 398-day cert lifetime caps, forces periodic rotation
OUT_DIR="."

while [ $# -gt 0 ]; do
  case "$1" in
    --ca-dir) CA_DIR="$2"; shift 2 ;;
    --cn) CN="$2"; shift 2 ;;
    --usage) USAGE="$2"; shift 2 ;;
    --san) SANS="$2"; shift 2 ;;
    --days) DAYS="$2"; shift 2 ;;
    --out-dir) OUT_DIR="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 1 ;;
  esac
done

if [ -z "$CA_DIR" ] || [ -z "$CN" ] || [ -z "$USAGE" ]; then
  echo "usage: $0 --ca-dir <dir> --cn <name> --usage server|client [--san ...] [--days N] [--out-dir <dir>]" >&2
  exit 1
fi
if [ "$USAGE" != "server" ] && [ "$USAGE" != "client" ]; then
  echo "--usage must be 'server' or 'client'" >&2
  exit 1
fi
# CN is interpolated directly into `openssl req -subj "/CN=$CN"`, which
# parses '/' as an RDN delimiter - an unvalidated CN containing '/' could
# inject additional subject fields. CNs here are meant to be short service
# names (they become Obelix namespaces), so a tight allowlist costs nothing.
if ! printf '%s' "$CN" | grep -qE '^[A-Za-z0-9._-]+$'; then
  echo "--cn must contain only letters, digits, '.', '_' and '-'" >&2
  exit 1
fi
if [ ! -f "$CA_DIR/ca.key" ] || [ ! -f "$CA_DIR/ca.crt" ]; then
  echo "no ca.key/ca.crt found in $CA_DIR - run scripts/pki/gen-ca.sh first" >&2
  exit 1
fi

mkdir -p "$OUT_DIR"
KEY="$OUT_DIR/$CN.key"
CSR="$OUT_DIR/$CN.csr"
CRT="$OUT_DIR/$CN.crt"
EXT="$OUT_DIR/$CN.ext"

openssl genrsa -out "$KEY" 4096
openssl req -new -key "$KEY" -subj "/CN=$CN" -out "$CSR"

{
  if [ "$USAGE" = "server" ]; then
    echo "extendedKeyUsage = serverAuth"
  else
    echo "extendedKeyUsage = clientAuth"
  fi
  if [ -n "$SANS" ]; then
    echo "subjectAltName = $SANS"
  fi
} > "$EXT"

openssl x509 -req -in "$CSR" -CA "$CA_DIR/ca.crt" -CAkey "$CA_DIR/ca.key" -CAcreateserial \
  -out "$CRT" -days "$DAYS" -sha256 -extfile "$EXT"
rm -f "$CSR" "$EXT"
chmod 600 "$KEY"

echo "Issued $USAGE certificate for CN=$CN:"
echo "  $CRT"
echo "  $KEY"
echo "Expires in $DAYS days - schedule reissuance (and updating wherever this"
echo "cert is deployed, then restarting the affected service) before then."
