# Azure IoT Hub X.509 — Test Fleet Workflow

Companion to `iot-certs.sh`. Steps 1–4 happen **once**. Steps 5–7 repeat **per device**.

Set this first, everything below assumes it:

```bash
export HUB=<your-iot-hub-name>          # just the name, not the .azure-devices.net part
export CERT_DIR=./iot-certs             # optional, this is the default
chmod +x iot-certs.sh
```

---

## ONE TIME — Steps 1 through 4

### Step 1. Get the firewall exception filed

Do this before the cert work, because it has a lead time and the cert work doesn't.

Request **outbound** access for the devices' subnet:

| Destination | Port | Why |
|---|---|---|
| `*.azure-devices.net` | 8883 | MQTT over TLS — the main path |
| `*.azure-devices.net` | 443 | MQTT over WebSockets — fallback if 8883 is denied |
| `global.azure-devices-provisioning.net` | 8883, 443 | DPS, if/when you stop hand-registering devices |

Two things to confirm while you're talking to netsec:

- **Is TLS inspection in play on this path?** If an appliance terminates and re-signs, device chain validation against DigiCert Global Root G2 fails. It presents as a cert error on your end, which will send you debugging the wrong thing for an hour.
- **Is 8883 acceptable at all?** If not, say so early — the Azure SDKs support MQTT over WebSockets on 443, so you have a real fallback. Slightly more overhead, much easier approval.

### Step 2. Create the test root CA

```bash
./iot-certs.sh init-ca
```

Produces `iot-certs/ca/ca.key` and `iot-certs/ca/ca.pem`. The key has no passphrase so bulk issuance stays scriptable — fine for a throwaway test fleet, don't reuse this CA for anything that matters.

### Step 3. Upload the CA cert to IoT Hub

Portal → your hub → **Security settings → Certificates → + Add**. Give it a name, upload `iot-certs/ca/ca.pem`.

> The upload picker only accepts `.pem` and `.cer`. These are naming conventions, not formats — what matters is that the file is PEM-encoded (base64 text starting with `-----BEGIN CERTIFICATE-----`), which everything this script writes already is. If you inherit a cert with some other extension, `head -1` tells you the encoding; a binary blob means DER, convert it with `openssl x509 -in in.cer -inform der -out out.pem -outform pem`.

**If you see a "set certificate status to verified on upload" checkbox, tick it and skip Step 4 entirely.**

### Step 4. Prove you own the CA  ← THE GOTCHA

If you didn't get the checkbox, the cert will sit there as **Unverified**, and every device that chains to it will fail auth with an error that does not mention this at all.

IoT Hub wants proof you hold the CA's private key. Click the uploaded cert → **Generate Verification Code**. You get a random string. Then:

```bash
./iot-certs.sh verify <paste-the-code-here>
```

That signs a throwaway cert whose **Common Name is the verification code**, using your CA key. Upload the resulting `iot-certs/ca/pop.pem` in the same portal dialog and hit Verify.

Status flips to **Verified**. You never touch this cert again.

> Verification codes expire (usually within the hour). If it times out, generate a new code and re-run `verify` — the old `pop.pem` is worthless, no harm done.

---

## PER DEVICE — Steps 5 through 7

### Step 5. Issue the leaf cert

```bash
./iot-certs.sh device sensor-01
./iot-certs.sh device sensor-01 sensor-02 sensor-03      # several at once
./iot-certs.sh device --from-file ids.txt                # one ID per line, # comments ok
```

Each device gets `iot-certs/devices/<id>/` containing:

| File | Purpose |
|---|---|
| `<id>.key` | private key, mode 600 — goes on the device, never leaves it |
| `<id>.pem` | the leaf cert — goes on the device |
| `<id>-chain.pem` | leaf + CA, for clients that want the full chain in one file |
| `<id>.csr` | signing request, keep or delete, doesn't matter |

**CN is set to the device ID, exactly as you typed it.** Case-sensitive. `Sensor-01` and `sensor-01` are two different devices as far as IoT Hub is concerned, and mismatches surface as a generic unauthorized error.

Everything issued also lands in `iot-certs/summary.csv` with thumbprints and expiry dates.

### Step 6. Register the device identity in IoT Hub

The script accumulates the right `az` commands as you issue certs:

```bash
HUB=$HUB bash iot-certs/register-devices.sh
```

Or by hand — note the two auth methods are different:

```bash
# CA-signed (what Steps 2–4 set up)
az iot hub device-identity create --hub-name $HUB --device-id sensor-01 --auth-method x509_ca

# Self-signed / thumbprint model (no CA needed, see below)
az iot hub device-identity create --hub-name $HUB --device-id sensor-01 \
  --auth-method x509_thumbprint --primary-thumbprint <sha1-from-summary.csv>
```

### Step 7. Smoke test before writing any device code

```bash
mosquitto_pub -h $HUB.azure-devices.net -p 8883 -i sensor-01 \
  -u "$HUB.azure-devices.net/sensor-01/?api-version=2021-06-30" \
  --cert iot-certs/devices/sensor-01/sensor-01.pem \
  --key  iot-certs/devices/sensor-01/sensor-01.key \
  --capath /etc/ssl/certs \
  -t "devices/sensor-01/messages/events/" -m '{"t":1}' -d
```

2021 04 21

mosquitto_pub -h wyoming-agg-node.azure-devices.net -p 8883 -i uuss-rm106 \
  -u "wyoming-agg-node.azure.devices.net/uuss-rm106/?api-version=2020-09-30" \
  --cert iot-certs/devices/uuss-rm106/uuss-rm106.pem \
  --key  iot-certs/devices/uuss-rm106/uuss-rm106.key \
  --capath /etc/ssl/certs \
  --debug \
  -t "devices/uuss-rm106/messages/events/" -m '{"t":1}' -d

No password — the certificate **is** the credential. If this publishes, your certs, your hub registration, and your firewall path are all good, and everything after this is application code.

Watch it land: `az iot hub monitor-events --hub-name $HUB`

Then copy `<id>.key` and `<id>.pem` onto the sensor and point your client at the same values.

---

## The other model: self-signed thumbprints

If you just want two or three devices talking today and don't care about a CA:

```bash
./iot-certs.sh device --self-signed gateway-a
```

No CA, no upload, no Step 4. You register the cert's SHA-1 thumbprint directly against the device identity (it's in `summary.csv`, and in the generated register script).

**Tradeoff:** every new device needs a manual thumbprint registration, and rotation means updating the hub each time. The CA model lets you issue a cert and have the device just work — which is the whole point once the fleet grows. Use self-signed to prove the plumbing, CA-signed for the actual test project.

---

## When it doesn't work

| Symptom | Likely cause |
|---|---|
| Connects then immediately drops, no useful error | CA still **Unverified** in the portal — Step 4 |
| Unauthorized, cert looks fine | CN doesn't exactly match the registered device ID (check case) |
| Unauthorized, CN is right | Device registered with the wrong `--auth-method` (`x509_ca` vs `x509_thumbprint`) |
| TLS handshake failure | Trust store missing DigiCert Global Root G2, **or** campus TLS inspection re-signing the connection |
| Connection times out, nothing in the logs | 8883 outbound blocked — retry with WebSockets on 443 |
| `openssl` rejects the leaf / hub rejects the leaf | Cert missing `CA:FALSE` — the script sets this explicitly, but hand-rolled certs often miss it |

Inspect anything: `./iot-certs.sh show sensor-01`
See everything issued: `./iot-certs.sh list`

Verify a chain by hand:

```bash
openssl verify -CAfile iot-certs/ca/ca.pem iot-certs/devices/sensor-01/sensor-01.pem
```

---

## Housekeeping

- Leaf certs default to **365 days**, CA to **10 years**. Override with `LEAF_DAYS` / `CA_DAYS`.
- `KEY_ALG=ec` switches to P-256 keys if you want smaller certs on constrained hardware. RSA 2048 is the default and the safer compatibility bet.
- To start completely over: `rm -rf iot-certs` and delete the CA from the portal. Nothing else persists.
- `iot-certs/` contains private keys. Keep it out of git.
