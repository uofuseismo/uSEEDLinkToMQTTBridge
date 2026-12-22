#!/usr/bin/env bash
#
# iot-certs.sh -- a small private CA for mutual TLS between the bridges and
#                 the MQTT relays (e.g., mosquitto)
#
# Subcommands:
#   init-ca                              create the root CA
#   client ID [ID...]                    client cert(s) for bridges/consumers;
#                                        CN = MQTT client ID
#   client --from-file ids.txt           read client IDs from a file, one per line
#   server NAME [--dns D]... [--ip A]... relay (broker) cert; the DNS names and IP
#                                        addresses go in the subjectAltName and
#                                        must include what clients connect to
#   show NAME                            dump cert details
#   list                                 show the summary table
#
# Env overrides:
#   CERT_DIR (./relay-certs)  CA_CN (seismic-relay-root-ca)  CA_DAYS (3650)
#   LEAF_DAYS (825)  KEY_ALG (rsa|ec)  RSA_BITS (2048)  EC_CURVE (prime256v1)
#
# NOTE: The CA key is written WITHOUT a passphrase so issuing stays scriptable.
#       Anyone with ca/ca.key can mint certificates your relays will trust:
#       keep it off the relays and agg nodes, ideally offline.

set -euo pipefail

CERT_DIR="${CERT_DIR:-./relay-certs}"
CA_CN="${CA_CN:-seismic-relay-root-ca}"
CA_DAYS="${CA_DAYS:-3650}"
LEAF_DAYS="${LEAF_DAYS:-825}"
KEY_ALG="${KEY_ALG:-rsa}"
RSA_BITS="${RSA_BITS:-2048}"
EC_CURVE="${EC_CURVE:-prime256v1}"

CONF="$CERT_DIR/openssl.cnf"
CA_KEY="$CERT_DIR/ca/ca.key"
CA_CRT="$CERT_DIR/ca/ca.pem"
SUMMARY="$CERT_DIR/summary.csv"

die() { printf 'error: %s\n' "$*" >&2; exit 1; }
info() { printf '  %s\n' "$*"; }

require_openssl() {
  command -v openssl >/dev/null 2>&1 || die "openssl not found in PATH"
}

# ---------------------------------------------------------------- config file

write_conf() {
  mkdir -p "$CERT_DIR/ca" "$CERT_DIR/clients" "$CERT_DIR/servers"
  cat > "$CONF" <<'EOF'
[ req ]
default_md         = sha256
distinguished_name = req_dn
prompt             = no
string_mask        = utf8only

[ req_dn ]
CN = placeholder

[ v3_ca ]
subjectKeyIdentifier   = hash
authorityKeyIdentifier = keyid:always,issuer
basicConstraints       = critical, CA:true
keyUsage               = critical, digitalSignature, cRLSign, keyCertSign

[ v3_client ]
subjectKeyIdentifier   = hash
authorityKeyIdentifier = keyid,issuer
basicConstraints       = critical, CA:false
keyUsage               = critical, digitalSignature, keyEncipherment
extendedKeyUsage       = clientAuth
EOF
}

gen_key() {
  local out="$1"
  case "$KEY_ALG" in
    rsa) openssl genrsa -out "$out" "$RSA_BITS" 2>/dev/null ;;
    ec)  openssl ecparam -name "$EC_CURVE" -genkey -noout -out "$out" ;;
    *)   die "KEY_ALG must be 'rsa' or 'ec' (got '$KEY_ALG')" ;;
  esac
  chmod 600 "$out"
}

fingerprint() { # $1 = cert
  openssl x509 -in "$1" -noout -fingerprint -sha256 | cut -d= -f2 | tr -d ':'
}

record() { # $1 = name, $2 = kind, $3 = cert, $4 = key
  [ -f "$SUMMARY" ] || echo "name,kind,cert,key,sha256_fingerprint,not_after" > "$SUMMARY"
  printf '%s,%s,%s,%s,%s,%s\n' "$1" "$2" "$3" "$4" "$(fingerprint "$3")" \
    "$(openssl x509 -in "$3" -noout -enddate | cut -d= -f2)" >> "$SUMMARY"
}

check_name() {
  [ -n "$1" ] || die "empty name"
  case "$1" in *[![:alnum:]-._]*) die "'$1' may only contain letters, digits, '-', '.', '_'" ;; esac
}

require_ca() {
  [ -f "$CA_CRT" ] || die "no CA yet -- run '$0 init-ca' first"
}

# Signs $1.csr with the CA using extensions in section $3 of file $2
sign() {
  openssl x509 -req -in "$1" -CA "$CA_CRT" -CAkey "$CA_KEY" -CAcreateserial \
    -days "$LEAF_DAYS" -sha256 -extfile "$2" -extensions "$3" -out "$4" 2>/dev/null
}

# ---------------------------------------------------------------- subcommands

cmd_init_ca() {
  [ -f "$CA_CRT" ] && die "CA already exists at $CA_CRT -- delete $CERT_DIR to start over"
  write_conf
  echo "Creating root CA (CN=$CA_CN, ${CA_DAYS}d, $KEY_ALG)..."
  gen_key "$CA_KEY"
  openssl req -x509 -new -key "$CA_KEY" -sha256 -days "$CA_DAYS" \
    -subj "/CN=$CA_CN" -config "$CONF" -extensions v3_ca -out "$CA_CRT"
  info "key : $CA_KEY   <-- keep private, off the relays"
  info "cert: $CA_CRT   <-- install on every relay and client"
}

new_client() {
  local id="$1"
  check_name "$id"
  local d="$CERT_DIR/clients/$id"
  mkdir -p "$d"
  local key="$d/$id.key" csr="$d/$id.csr" crt="$d/$id.crt"
  gen_key "$key"
  openssl req -new -key "$key" -subj "/CN=$id" -config "$CONF" -out "$csr"
  sign "$csr" "$CONF" v3_client "$crt"
  rm -f "$csr"
  record "$id" client "$crt" "$key"
  info "$id -> $crt"
}

cmd_client() {
  local ids=()
  while [ $# -gt 0 ]; do
    case "$1" in
      --from-file) [ -n "${2:-}" ] || die "--from-file needs a path"
                   while IFS= read -r line; do
                     line="${line%%#*}"; line="$(echo "$line" | tr -d '[:space:]')"
                     [ -n "$line" ] && ids+=("$line")
                   done < "$2"; shift 2 ;;
      -*)          die "unknown flag $1" ;;
      *)           ids+=("$1"); shift ;;
    esac
  done
  [ "${#ids[@]}" -gt 0 ] || die "no client IDs given"
  require_ca
  write_conf
  echo "Issuing ${#ids[@]} client cert(s)..."
  for id in "${ids[@]}"; do new_client "$id"; done
  echo
  echo "Bridge ini: certificateAuthorityFile=$CA_CRT certificateFile=<id>.crt keyFile=<id>.key"
}

cmd_server() {
  local name="${1:-}"
  [ -n "$name" ] || die "usage: $0 server NAME [--dns D]... [--ip A]..."
  shift
  check_name "$name"
  local sans=()
  while [ $# -gt 0 ]; do
    case "$1" in
      --dns) [ -n "${2:-}" ] || die "--dns needs a name"; sans+=("DNS:$2"); shift 2 ;;
      --ip)  [ -n "${2:-}" ] || die "--ip needs an address"; sans+=("IP:$2"); shift 2 ;;
      *)     die "unknown argument $1" ;;
    esac
  done
  [ "${#sans[@]}" -gt 0 ] || die "give at least one --dns or --ip that clients connect to"
  require_ca
  write_conf
  local d="$CERT_DIR/servers/$name"
  mkdir -p "$d"
  local key="$d/$name.key" csr="$d/$name.csr" crt="$d/$name.crt" ext="$d/extensions.cnf"
  local joined
  joined="$(IFS=,; echo "${sans[*]}")"
  cat > "$ext" <<EOF
[ v3_server ]
subjectKeyIdentifier   = hash
authorityKeyIdentifier = keyid,issuer
basicConstraints       = critical, CA:false
keyUsage               = critical, digitalSignature, keyEncipherment
extendedKeyUsage       = serverAuth
subjectAltName         = $joined
EOF
  gen_key "$key"
  openssl req -new -key "$key" -subj "/CN=$name" -config "$CONF" -out "$csr"
  sign "$csr" "$ext" v3_server "$crt"
  rm -f "$csr" "$ext"
  record "$name" server "$crt" "$key"
  info "$name -> $crt  ($joined)"
  echo
  echo "mosquitto.conf on $name:"
  cat <<EOF
  listener 8883
  cafile   /etc/mosquitto/certs/ca.pem
  certfile /etc/mosquitto/certs/$name.crt
  keyfile  /etc/mosquitto/certs/$name.key
  require_certificate true
  use_identity_as_username true   # the client cert's CN becomes the user for ACLs
EOF
}

cmd_show() {
  local name="${1:-}"
  [ -n "$name" ] || die "usage: $0 show <name>"
  local crt
  for crt in "$CERT_DIR/clients/$name/$name.crt" "$CERT_DIR/servers/$name/$name.crt" ""; do
    [ -n "$crt" ] && [ -f "$crt" ] && break
  done
  [ -n "$crt" ] || die "no client or server cert named $name"
  openssl x509 -in "$crt" -noout -subject -issuer -dates \
    -ext basicConstraints,keyUsage,extendedKeyUsage,subjectAltName
  echo "sha256: $(fingerprint "$crt")"
}

cmd_list() {
  [ -f "$SUMMARY" ] || die "nothing issued yet"
  column -s, -t < "$SUMMARY" 2>/dev/null || cat "$SUMMARY"
}

usage() { sed -n '3,25p' "$0" | sed 's/^# \{0,1\}//'; }

require_openssl
case "${1:-}" in
  init-ca) shift; cmd_init_ca "$@" ;;
  client)  shift; cmd_client "$@" ;;
  server)  shift; cmd_server "$@" ;;
  show)    shift; cmd_show "$@" ;;
  list)    shift; cmd_list "$@" ;;
  *)       usage; exit 1 ;;
esac
