# scio-db

[Scio](https://spotify.github.io/scio/) / [Apache Beam](https://beam.apache.org/) examples: code for posts and talks, PoCs, and reproductions of Beam and Scio issues.

## MediationService

Streaming pipeline that sends async HTTP requests **without duplicates**, using Beam **State & Timers** instead of an external cache.

![Pub/Sub feeds one Dataflow job. The job validates and keys each notification, its State and Timer DoFn holds back the keys it already knows, and its HTTP client posts the new ones to the endpoint. Invalid notifications go to Cloud Storage](docs/assets/diagrams/mediation-architecture.svg)

**A notification costs one HTTP request per TTL**, however many times it arrives. This is what one run did:

![Three notifications arrive every three seconds each, with a TTL of 10 seconds. Each one is sent, held back three times as a duplicate, and sent again once the Timer has cleared its State. The third one fails first, and is held back all the same](docs/assets/timelines/state-and-ttl.svg)

| | |
|---|---|
| 📖 Design and details | [mediation/README.md](src/main/scala/com.db.myproject/mediation/README.md) |
| 🧪 Tests, spec by spec | [TESTING.md](src/test/scala/mediation/TESTING.md) |
| ⚙️ Core DoFn | [StateBaseAsyncDoFn](src/main/scala/com.db.myproject/mediation/http/state/StateBaseAsyncDoFn.java), and [how it works](src/main/scala/com.db.myproject/mediation/README.md#implementation) |
| 🔌 HTTP clients | [Akka, ZIO (WIP) or your own](src/main/scala/com.db.myproject/mediation/http/clients) |
| 📝 Post | [Medium](https://medium.com/@serna.alberto.eng/avoid-http-requests-duplicates-in-apache-beam-with-scio-a-custom-baseasyncdofn-and-state-and-2c7d63059ab3) |
| 💡 Scio proposal | [spotify/scio#5055](https://github.com/spotify/scio/issues/5055) |

### Run the tests

No GCP project and no internet needed: `TestStream` plays PubSub and the HTTP endpoint is faked, or mocked by a server in the JVM.

```bash
sbt test
sbt "testOnly mediation.StateAndTimerSpec"
```

| Spec | What it tests |
|---|---|
| `StateAndTimerSpec` | State & Timer: duplicates, TTL, initial load |
| `WindowingSpec` | global vs fixed vs sliding windows |
| `DuplicatesSpec` | what is sent, held back and sent again, second by second |
| `AsyncBehaviourSpec` | the async side of the DoFn: requests in flight, bundles, failures, retries |
| `AkkaHttpClientSpec` | the Akka HTTP client against a local server |
| `MediationPipelineSpec`, `MediationServiceJobSpec` | the pipeline, and `main` from end to end |

### Run it on your laptop

The pipeline on the DirectRunner, with a generator in the place of PubSub and a mock endpoint in the same JVM:

```bash
sbt "runMain com.db.myproject.mediation.testing.MediationServiceLocal --run-seconds=30 --ttl-seconds=10"
```

More in [TESTING.md](src/test/scala/mediation/TESTING.md), with a figure for each spec.

### Redraw the figures

| Figure | Drawn from | To redraw it |
|---|---|---|
| [timelines](docs/assets/timelines) | what the pipeline did: `DuplicatesSpec` leaves it in `target/outcomes/` | `sbt "testOnly mediation.DuplicatesSpec"`, then `python3 scripts/doc/render_timelines.py --fix` |
| [diagrams](docs/assets/diagrams) | the `.d2` file beside each SVG ([D2](https://d2lang.com)) | `python3 scripts/doc/render_diagrams.py --fix` |

`python3 scripts/doc/check_docs.py` finds broken links and anchors, and figures that no document shows.

## Talks (Beam Summit 2024)

**[Avoid HTTP Request Duplicates with SCIO, a custom AsyncHttpParDoFn and State & Timers](https://beamsummit.org/sessions/2024/avoid-http-request-duplicates-with-scio-a-custom-asynchttppardofn-and-state-timers/)**: the story behind MediationService.

[![Watch on YouTube](https://img.youtube.com/vi/ae7Zi_U4S1A/hqdefault.jpg)](https://www.youtube.com/watch?v=ae7Zi_U4S1A)

**[Drools ParDo and SCIO: a goodbye microservices tale](https://beamsummit.org/sessions/2024/drools-pardo-and-scio-a-goodbye-microservices-tale/)**: related talk on running business rules on Dataflow (code not included here).

## Branches

| Branch | Content |
|---|---|
| `main` | Latest version |
| `cleanup-for-medium` | Code linked from the Medium post |
| `develop` | Original proposal linked from scio#5055 |

IntelliJ plugins: Scio, HOCON.
