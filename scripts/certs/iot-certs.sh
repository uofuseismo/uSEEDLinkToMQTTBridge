#!/usr/bin/env bash
#
# iot-certs.sh -- generate test X.509 material for Azure IoT Hub (MQTT / port 8883)
#
# All certificates are written PEM-encoded with a .pem extension, which is what
# the IoT Hub portal upload picker accepts (it allows only .pem and .cer).
#
# Subcommands:
#   init-ca                        create the test root CA
#   device ID [ID...]              create CA-signed leaf cert(s), CN = device ID
#   device --self-signed ID [...]  create self-signed leaf(s) for the thumbprint model
#   device --from-file ids.txt     read device IDs from a file, one per line
#   verify CODE                    create the proof-of-possession cert for IoT Hub
#   show ID                        dump cert details + thumbprints
#   list                           show the summary table
#
# Env overrides:
#   CERT_DIR (./iot-certs)  CA_CN (test-fleet-root-ca)  CA_DAYS (3650)
#   LEAF_DAYS (365)  KEY_ALG (rsa|ec)  RSA_BITS (2048)  EC_CURVE (prime256v1)
#
# NOTE: CA key is generated WITHOUT a passphrase so bulk issuance stays scriptable.
#       That is fine for a throwaway test fleet. Do not reuse this CA for anything real.

set -euo pipefail

CERT_DIR="${CERT_DIR:-./iot-certs}"
CA_CN="${CA_CN:-test-fleet-root-ca}"
CA_DAYS="${CA_DAYS:-3650}"
LEAF_DAYS="${LEAF_DAYS:-365}"
KEY_ALG="${KEY_ALG:-rsa}"
RSA_BITS="${RSA_BITS:-2048}"
EC_CURVE="${EC_CURVE:-prime256v1}"

CONF="$CERT_DIR/openssl.cnf"
CA_KEY="$CERT_DIR/ca/ca.key"
CA_CRT="$CERT_DIR/ca/ca.pem"
SUMMARY="$CERT_DIR/summary.csv"
REGISTER="$CERT_DIR/register-devices.sh"

die() { printf 'error: %s\n' "$*" >&2; exit 1; }
info() { printf '  %s\n' "$*"; }

require_openssl() {
  command -v openssl >/dev/null 2>&1 || die "openssl not found in PATH"
  case "$(openssl version)" in
    LibreSSL*) printf 'warning: LibreSSL detected (macOS default). If signing fails, install OpenSSL 3 via brew.\n' >&2 ;;
  esac
}

# ---------------------------------------------------------------- config file

write_conf() {
  mkdir -p "$CERT_DIR/ca" "$CERT_DIR/devices"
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

[ v3_leaf ]
subjectKeyIdentifier   = hash
authorityKeyIdentifier = keyid,issuer
basicConstraints       = critical, CA:false
keyUsage               = critical, digitalSignature, keyEncipherment
extendedKeyUsage       = clientAuth

[ v3_leaf_selfsigned ]
subjectKeyIdentifier = hash
basicConstraints     = critical, CA:false
keyUsage             = critical, digitalSignature, keyEncipherment
extendedKeyUsage     = clientAuth

[ v3_pop ]
basicConstraints = critical, CA:false
keyUsage         = critical, digitalSignature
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

thumb() { # $1 = cert, $2 = sha1|sha256
  openssl x509 -in "$1" -noout -fingerprint -"$2" | cut -d= -f2 | tr -d ':'
}

assert_pem() { # cheap guard: everything we hand to the portal must be base64 PEM
  head -1 "$1" | grep -q -- '-----BEGIN CERTIFICATE-----' \
    || die "$1 is not PEM-encoded -- portal upload will reject it"
}

# ---------------------------------------------------------------- subcommands

cmd_init_ca() {
  [ -f "$CA_CRT" ] && die "CA already exists at $CA_CRT -- delete $CERT_DIR to start over"
  write_conf
  echo "Creating root CA (CN=$CA_CN, ${CA_DAYS}d, $KEY_ALG)..."
  gen_key "$CA_KEY"
  openssl req -x509 -new -key "$CA_KEY" -sha256 -days "$CA_DAYS" \
    -subj "/CN=$CA_CN" -config "$CONF" -extensions v3_ca -out "$CA_CRT"
  assert_pem "$CA_CRT"
  info "key : $CA_KEY"
  info "cert: $CA_CRT   <-- upload this to IoT Hub > Certificates"
  echo
  echo "Next: upload $CA_CRT, then run '$0 verify <code>' with the code IoT Hub shows you."
}

new_device() {
  local id="$1" self="$2"
  [ -n "$id" ] || die "empty device ID"
  case "$id" in *[![:alnum:]-._:]*) die "device ID '$id' has characters IoT Hub may reject" ;; esac

  local d="$CERT_DIR/devices/$id"
  mkdir -p "$d"
  local key="$d/$id.key" csr="$d/$id.csr" crt="$d/$id.pem" chain="$d/$id-chain.pem"

  gen_key "$key"

  if [ "$self" = "yes" ]; then
    openssl req -x509 -new -key "$key" -sha256 -days "$LEAF_DAYS" \
      -subj "/CN=$id" -config "$CONF" -extensions v3_leaf_selfsigned -out "$crt"
    cp "$crt" "$chain"
  else
    [ -f "$CA_CRT" ] || die "no CA yet -- run '$0 init-ca' first"
    openssl req -new -key "$key" -subj "/CN=$id" -config "$CONF" -out "$csr"
    openssl x509 -req -in "$csr" -CA "$CA_CRT" -CAkey "$CA_KEY" -CAcreateserial \
      -days "$LEAF_DAYS" -sha256 -extfile "$CONF" -extensions v3_leaf -out "$crt" 2>/dev/null
    cat "$crt" "$CA_CRT" > "$chain"
  fi
  assert_pem "$crt"

  local t1 t256
  t1="$(thumb "$crt" sha1)"
  t256="$(thumb "$crt" sha256)"

  [ -f "$SUMMARY" ] || echo "device_id,mode,cert,key,sha1_thumbprint,sha256_thumbprint,not_after" > "$SUMMARY"
  printf '%s,%s,%s,%s,%s,%s,%s\n' "$id" \
    "$([ "$self" = yes ] && echo self-signed || echo ca-signed)" \
    "$crt" "$key" "$t1" "$t256" \
    "$(openssl x509 -in "$crt" -noout -enddate | cut -d= -f2)" >> "$SUMMARY"

  [ -f "$REGISTER" ] || { echo '#!/usr/bin/env bash'; echo 'HUB="${HUB:?set HUB to your IoT Hub name}"'; } > "$REGISTER"
  if [ "$self" = "yes" ]; then
    echo "az iot hub device-identity create --hub-name \"\$HUB\" --device-id $id --auth-method x509_thumbprint --primary-thumbprint $t1 --secondary-thumbprint $t1" >> "$REGISTER"
  else
    echo "az iot hub device-identity create --hub-name \"\$HUB\" --device-id $id --auth-method x509_ca" >> "$REGISTER"
  fi
  chmod +x "$REGISTER"

  info "$id -> $crt  (sha1 $t1)"
}

cmd_device() {
  local self=no ids=()
  while [ $# -gt 0 ]; do
    case "$1" in
      --self-signed) self=yes; shift ;;
      --from-file)   [ -n "${2:-}" ] || die "--from-file needs a path"
                     while IFS= read -r line; do
                       line="${line%%#*}"; line="$(echo "$line" | tr -d '[:space:]')"
                       [ -n "$line" ] && ids+=("$line")
                     done < "$2"; shift 2 ;;
      -*)            die "unknown flag $1" ;;
      *)             ids+=("$1"); shift ;;
    esac
  done
  [ "${#ids[@]}" -gt 0 ] || die "no device IDs given"
  write_conf
  echo "Issuing ${#ids[@]} device cert(s)..."
  for id in "${ids[@]}"; do new_device "$id" "$self"; done
  echo
  echo "Summary : $SUMMARY"
  echo "Register: HUB=<your-hub> bash $REGISTER"
}

cmd_verify() {
  local code="${1:-}"
  [ -n "$code" ] || die "usage: $0 verify <verification-code-from-portal>"
  [ -f "$CA_CRT" ] || die "no CA yet"
  local d="$CERT_DIR/ca"
  gen_key "$d/pop.key"
  openssl req -new -key "$d/pop.key" -subj "/CN=$code" -config "$CONF" -out "$d/pop.csr"
  openssl x509 -req -in "$d/pop.csr" -CA "$CA_CRT" -CAkey "$CA_KEY" -CAcreateserial \
    -days 30 -sha256 -extfile "$CONF" -extensions v3_pop -out "$d/pop.pem" 2>/dev/null
  assert_pem "$d/pop.pem"
  info "upload this as the verification cert: $d/pop.pem"
}

cmd_show() {
  local id="${1:-}"
  [ -n "$id" ] || die "usage: $0 show <device-id>"
  local crt="$CERT_DIR/devices/$id/$id.pem"
  [ -f "$crt" ] || die "no cert at $crt"
  openssl x509 -in "$crt" -noout -subject -issuer -dates -ext basicConstraints,keyUsage,extendedKeyUsage
  echo "sha1  : $(thumb "$crt" sha1)"
  echo "sha256: $(thumb "$crt" sha256)"
}

cmd_list() {
  [ -f "$SUMMARY" ] || die "nothing issued yet"
  column -s, -t < "$SUMMARY" 2>/dev/null || cat "$SUMMARY"
}

usage() { sed -n '3,23p' "$0" | sed 's/^# \{0,1\}//'; }

require_openssl
case "${1:-}" in
  init-ca) shift; cmd_init_ca "$@" ;;
  device)  shift; cmd_device "$@" ;;
  verify)  shift; cmd_verify "$@" ;;
  show)    shift; cmd_show "$@" ;;
  list)    shift; cmd_list "$@" ;;
  *)       usage; exit 1 ;;
esac
