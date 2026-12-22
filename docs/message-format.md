# Message format

This is the contract between `uSEEDLinkToMQTTBridge` and anything that
consumes its messages from an MQTT relay. The bridge's job ends when a
message reaches the relay. Storage, de-duplication and backfill belong to
the consumers.

## Topic

```
<topicPrefix>/<clientIdentifier>        e.g. mseed-packets/aggnode-uvu-01-a
```

- The topic identifies the **publisher** (one bridge instance), not the data.
  A message holds records from many stations and channels.
- `topicPrefix` defaults to `mseed-packets`. `topic` in the ini overrides the
  whole topic.
- To receive everything, subscribe to `mseed-packets/#`.
- Do not parse the topic for network, station or channel; use the records
  themselves.

## Payload

- One or more complete miniSEED records, concatenated, exactly as the
  SEEDLink server sent them. Nothing is unpacked or re-encoded.
- Records may be miniSEED 2 or miniSEED 3, and both can appear in one
  message. libmseed 3 reads either. Split a payload by parsing records one
  after another (e.g. `ms3_detect` and `msr3_parse`).
- A payload is at most `maximumPayloadSizeInBytes` (default 5120), except
  that a single record larger than that is sent alone.
- All records in one message come from the same SEEDLink server (see
  `seedlink-server` below).

## MQTT 5 properties

MQTT 5 is the default. MQTT 3.1.1 messages have the same topic and payload
but **none of these properties**.

| Property | Kind | Example | Meaning |
|---|---|---|---|
| Content type | MQTT 5 content type | `application/vnd.fdsn.mseed` | The IANA media type for miniSEED (versions 2 and 3). |
| `session` | user property | `5f0c9a…` (32 hex characters) | Random ID chosen when the bridge starts. A new value means the publisher restarted. |
| `message` | user property | `1`, `2`, `3`, … | Message number within the session. It increases by exactly one for each message the publisher sent. |
| `records-dropped` | user property | `0` | Running total, for this session, of records discarded before sending, e.g. purged because a queue was full. |
| `seedlink-server` | user property | `127.0.0.1:18000` | The SEEDLink server the records came from. Sequence numbers are only meaningful relative to this server. |
| `seedlink-sequences` | user property | `88123,88131,88140` | The SEEDLink sequence number of each record, in payload order. |

### What the numbers mean

- **`message` detects lost messages.** Within one `session`, a jump (e.g.
  `41` then `43`) means a message was lost after it left the publisher: in
  the network, the relay, or the relay's offline queue. Repeats are
  duplicates.
- **`records-dropped` detects loss before sending.** Those records never got
  a message number. Compare its value across messages.
- **`seedlink-sequences` is for de-duplication and future replay, not gap
  detection.** A SEEDLink sequence number is the order in which that server
  received a packet:
  - It is **not time order**: late data gets a higher number.
  - It is **not contiguous** for a subset of the server's streams, because
    other streams' packets are interleaved. Jumps are normal.
  - It is **specific to one server**, and resets if that server's ring is
    reset.

## Delivery

- QoS 1 by default: at least once. **Expect duplicates** after reconnects;
  they repeat the same `session` and `message`.
- Order is not guaranteed across reconnects. Within a record, time order is
  whatever the data logger produced; across records, use the record times.
- A message is sent when it is full or when `maximumBatchDelayInMilliseconds`
  (default 1000) has passed since its first record.
- Messages are held in memory only, in two bounded queues: records waiting
  between SEEDLink and the publisher (`General.maximumQueueLengthInRecords`,
  default 10000) and messages waiting for the relay (`MQTT.maximumQueueSizeInBytes`,
  default 64 MiB). When either fills, the **oldest** waiting data is purged so
  the newest gets through. Records are also lost if the process exits before
  the relay acknowledges them. All of these are logged and counted in
  `records-dropped`.

## Two relays

For availability, run one bridge per relay, each with its own SEEDLink
connection and client identifier (e.g. `aggnode-uvu-01-a` and
`aggnode-uvu-01-b`). Consumers that want both paths should:

1. subscribe to both relays,
2. detect gaps per path with `session` and `message`, and
3. remove duplicates across paths with `seedlink-server` plus each record's
   entry in `seedlink-sequences`. Both bridges read the same SEEDLink
   server, so these match across relays, while `session` and `message`
   differ.
