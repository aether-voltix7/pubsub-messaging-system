# Publish-Subscribe Messaging System

A broker-based publish-subscribe middleware in Python with **topic-based filtering**, **durable (persistent) queues** and **at-least-once delivery**. Publishers send messages to topics, a central broker routes each message only to the subscribers of that topic, and messages for a subscriber that is offline are kept in SQLite until it reconnects.

The project is built around a **Stock Price Alert System**:

| Role | client_id | Topics |
|---|---|---|
| Publisher A, Stock Exchange Feed | `stock-exchange` | `stocks.tech`, `stocks.banking` |
| Publisher B, Crypto Feed | `crypto-feed` | `crypto` |
| Subscriber 1, Tech Investor | `tech-investor` | `stocks.tech` |
| Subscriber 2, Bank Analyst | `bank-analyst` | `stocks.banking`, `crypto` |
| Subscriber 3, Crypto Trader | `crypto-trader` | `crypto` |

Everything uses the Python standard library only: TCP sockets, threads, `sqlite3`, newline-delimited JSON and `unittest`.

## Requirements

* Python 3.8 or newer (developed and tested with Python 3.12 on Windows).
* No packages to install. `requirements.txt` lists none, so `pip install -r requirements.txt` is optional and installs nothing.

Run every command below from the **repository root** (the folder that contains this README). The code uses absolute imports such as `from common import protocol`, and the subscribers keep their seen-ID files in the current folder.

## Quick start: run the whole demo

```
python -m demo.run_demo
```

This starts the broker (with a SQLite store in `demo.db`), the three subscribers and then the two publishers.

* **On Windows**, seven titled console windows tile the whole desktop (everything except the taskbar): the broker log and the **control panel** on top, the two publishers in the middle, and the three subscribers along the bottom. Each window's font is sized so its lines fit. The terminal you started from is minimised; type commands in the CONTROL PANEL window. The windows use the classic console host (`conhost.exe`) because Windows Terminal does not allow programs to position windows. Add `--no-tile` to open untiled windows in your default terminal instead.
* **On macOS and Linux** (or with `--layout single`), everything runs in one terminal and each line is prefixed with the process name.

Type commands at the `demo>` prompt:

| Command | What it does |
|---|---|
| `status` | Shows which processes are running |
| `kill <name>` | Hard-kills a process, like a crash: it gets no chance to send DISCONNECT |
| `start <name>` | Starts it again with the same client_id |
| `restart <name>` | `kill`, then `start` |
| `stats` | Per subscriber: messages routed, ACKed, pending in storage and displayed, with a no-loss check |
| `quit` | Stops everything |

Names: `broker`, `tech`, `bank`, `trader`, `exchange`, `feed` (or the full client_ids).

Each run starts clean: the launcher deletes `demo.db` and the subscribers' `.seen_<id>.txt` files from the previous run, so an old backlog does not flood the demo. Useful options:

| Option | Default | Purpose |
|---|---|---|
| `--keep-state` | off | Keep `demo.db` and the seen-ID files from the last run |
| `--ack-timeout SECONDS` | 5 | Broker redelivery timeout |
| `--interval SECONDS` | 2 | Time between price updates from each feed |
| `--port PORT` | 5555 | Broker port |
| `--store memory` | sqlite | Use the volatile in-memory store instead of SQLite |
| `--layout single` | windows on Windows | Run everything in one terminal |
| `--no-tile` | off | Windows: untiled windows in your default terminal |
| `--print-commands` |  | Print the six commands to run in your own terminals, then exit |

## Live control dashboard

```
python -m dashboard
```

Opens a control room in your browser (http://127.0.0.1:8765) that runs the real system and lets you drive every function by hand:

* **Diagram:** publishers, the broker and subscribers, with every PUBLISH, DELIVER and ACK drawn as a packet in its topic's colour. A subscriber that is offline shows the messages queued for it at the broker.
* **Publish:** any publisher id, any topic, and a price alert, plain text or JSON payload, one message or a burst. The topic field shows live which subscribers a topic reaches. "Lose PUBACK" makes the broker's confirmation disappear so the publisher has to retry.
* **Subscribers:** add one with any client id and topic patterns (`*` and `#` wildcards), subscribe or unsubscribe at runtime, crash it, disconnect it cleanly, reconnect it, or make it drop its ACKs.
* **Broker:** crash the broker process (a hard kill) and start it again with the SQLite or in-memory store.
* **Tabs:** a plain-language message flow, the raw broker log, the SQLite store (messages and per-subscriber delivery state, read straight from the database) and a protocol console that sends hand-written JSON frames to the broker.
* **Test scenarios:** six guided tests with captions: topic filtering, wildcards, subscriber crash and catch-up, lost ACK, lost PUBACK, and broker crash with durable recovery. Press `N` for the next step.

The broker runs as its own process (`python -m broker`), and the clients are the real `PublisherClient` and `SubscriberClient` from this repository. The only additions are the two fault switches (drop ACKs, lose a PUBACK). State is kept in `.dashboard/` and cleared each time the dashboard starts. Options: `--port` (broker, default 5555), `--web-port` (default 8765), `--no-feeds`, `--no-browser`. Close the demo launcher first if it is running, because both use port 5555.

## Running each component by hand

Open six terminals in the repository root and start them in this order: the broker, the subscribers, then the publishers.

```
python -m broker --store sqlite --db broker.db
python -m subscriber.client --id tech-investor --topics stocks.tech
python -m subscriber.client --id bank-analyst  --topics stocks.banking crypto
python -m subscriber.client --id crypto-trader --topics crypto
python -m demo.feeds --feed stocks
python -m demo.feeds --feed crypto
```

Stop any of them with Ctrl+C. A subscriber that is stopped stays subscribed on the broker; start it again with the same `--id` and it receives everything it missed. To send a single test message: `python -m publisher.client --topic stocks.tech --symbol AAPL --price 191.20`.

Broker options (`python -m broker --help`):

| Option | Default | Purpose |
|---|---|---|
| `--host` / `--port` | 127.0.0.1 / 5555 | Listening address |
| `--store sqlite\|memory` | sqlite | Durable SQLite store, or in-memory (lost on restart) |
| `--db FILE` | broker.db | SQLite file |
| `--ack-timeout SECONDS` | 5.0 | Redelivery timeout; doubles on each retry, capped at 8 times the base |
| `--max-inflight N` | 32 | Un-ACKed messages allowed per subscriber before the rest wait in the queue |
| `--log-level` | INFO | DEBUG, INFO or WARNING |

## Live demo script

With `python -m demo.run_demo` running:

1. **Filtering.** The Tech Investor window shows only `stocks.tech`, the Crypto Trader only `crypto`, and the Bank Analyst both `stocks.banking` and `crypto`. The broker logs every routing decision, for example `PUBLISH stock-exchange [stocks.tech] msg_id=... -> tech-investor`.
2. **Crash a subscriber.** Type `kill bank`. The broker logs `DETACH bank-analyst: ... remain pending in storage`, and both publishers keep running.
3. **Messages queue up.** Wait a few seconds, then type `stats`. The `pending` column for `bank-analyst` keeps growing while it is offline.
4. **Catch-up.** Type `start bank`. The broker logs `CATCH-UP bank-analyst: N pending message(s) queued in order`, and the Bank Analyst shows the missed alerts in order, tagged `[BACKLOG]`, before live alerts resume.
5. **Nothing lost.** Type `stats` again. Every subscriber shows `pending 0`, `displayed` equal to `routed`, and `OK: every routed message shown and ACKed`.
6. **Broker restart (stretch goal).** Type `kill broker`, then `start broker`. The broker logs `N durable subscriber(s) restored`, subscribers reconnect by themselves within a few seconds, and any message stored before the crash is delivered. Price updates published while the broker was down fail at the publisher (`[PUBLISH FAILED]`, then `Could not publish ...; the next update will try again`). That is expected: those messages never got a PUBACK, so the broker never promised to deliver them.

## Delivery guarantees in one paragraph

A publisher sends `PUBLISH` with a unique `msg_id` and resends the **same** id until it gets a `PUBACK`. The broker writes the message to storage **before** sending `PUBACK`, and stores each `msg_id` once, so a retry is answered with `PUBACK duplicate: true` and is not delivered twice. The broker sends `DELIVER` to each matching subscriber and keeps the message pending until that subscriber sends `ACK`; without an ACK it resends after the timeout, and an offline subscriber gets all its pending messages, in order, when it reconnects. A subscriber shows a message, records its `msg_id` in `.seen_<id>.txt`, and only then sends `ACK`; a duplicate is ACKed again but not shown twice. The result is at-least-once delivery with effectively-once processing. The full specification is in [PROTOCOL.md](PROTOCOL.md).

## Running the tests

```
python -m unittest discover -s tests -t . -v
```

61 tests, about 10 seconds:

| Suite | Tests | Covers |
|---|---|---|
| `tests/test_broker.py` | 27 | Broker over raw sockets: routing, wildcards, ACK and redelivery, catch-up, takeover, protocol errors |
| `tests/test_routing.py` | 6 | End to end with the real publisher and subscriber clients: the full scenario, wildcards, unsubscribe, ordering |
| `tests/test_faults.py` | 7 | Fault injection: lost ACK, offline catch-up, broker restart with SQLite, duplicate publish, publisher reconnect, takeover, flow control |
| `tests/test_storage.py` | 4 | SQLite store: ordering, ACK removal, restart survival, cleanup |
| `tests/test_storage_contract.py` | 17 | The storage contract, run against both the in-memory and the SQLite store |

The test plan, with each case mapped to a protocol guarantee and the broker log line that shows it, is in [tests/TEST_PLAN.md](tests/TEST_PLAN.md). To demonstrate a lost ACK in isolation, run `python -m unittest tests.test_faults.FaultTestCase.test_lost_ack_triggers_retransmit_then_stops -v`; set logging to INFO at the top of `tests/test_faults.py` to see the `RETRANSMIT ... attempt=2` lines.

## Repository layout

| Path | Contents | Owner |
|---|---|---|
| `PROTOCOL.md`, `common/protocol.py` | Wire protocol (v1, frozen): framing, message types, validation | Jainar |
| `broker/server.py` | Multi-client TCP server, one thread per connection | Jainar |
| `broker/router.py` | Subscription registry and topic matching (`*`, `#` wildcards) | Jainar |
| `broker/delivery.py` | Per-subscriber queues, ACK tracking, retransmission, reconnect catch-up | Jainar |
| `storage/interface.py`, `storage/memory_store.py` | Storage interface and in-memory store | Jainar |
| `storage/queue_store.py`, `docs/labrador_schema.md` | SQLite durable store and its schema | Labrador |
| `subscriber/client.py` | Subscriber client | Tortuya |
| `publisher/client.py`, `demo/feeds.py`, `demo/run_demo.py` | Publisher client, simulated price feeds, demo launcher | Jurquina |
| `dashboard/` | Live control dashboard (`python -m dashboard`) | Jainar |
| `tests/` | Broker, storage and end-to-end tests; test plan | Jainar, Labrador, Gaitano |
| `CONTRIBUTING.md` | Integration contracts and merge checklist | Jainar |

## Troubleshooting

* **"something is already listening on 127.0.0.1:5555"**: another broker is still running. Close it, or use `--port`.
* **A flood of old `[BACKLOG]` messages when starting by hand**: `broker.db` still holds the previous run. Stop the broker, delete `broker.db*` and `.seen_*.txt`, and start again. The launcher does this for you with its own `demo.db`.
* **`ModuleNotFoundError: No module named 'common'`**: the command was run from another folder. `cd` to the repository root.
* **A Windows console window closes straight away**: run that command by hand (see `--print-commands`) to read the error.

## Team

| Member | Module |
|---|---|
| Kristopher Edz Jainar | M1 broker core, protocol, integration (team lead) |
| William Labrador Jr. | M2 durable SQLite storage |
| Mark Luigi Tortuya | M3 subscriber client |
| Joaquin Daniel Jurquina | M4 publisher client, price feeds, demo |
| Seth Kyrios Gaitano | M5 QA, fault testing, documentation |

## References

Coulouris, G., Dollimore, J., Kindberg, T., & Blair, G. (2012). *Distributed Systems: Concepts and Design* (5th ed.). Addison-Wesley.

* Ch. 4, Interprocess communication: TCP streams and external data representation (JSON framing).
* Ch. 5, Remote invocation: request-reply retries and at-least-once semantics (PUBLISH/PUBACK, DELIVER/ACK).
* Ch. 6, Indirect communication: publish-subscribe systems and message queues (Sec. 6.3, 6.4).
* Ch. 7, Operating system support: thread-per-connection servers.

**Third-party code:** none. All code was written by the team using the Python standard library only.
