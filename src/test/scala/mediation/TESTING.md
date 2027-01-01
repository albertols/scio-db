# Testing mediation-service

Everything runs on your laptop with the DirectRunner: no GCP project, no internet, and nobody waits for a TTL. The pipeline itself is in
[mediation-service](../../../main/scala/com.db.myproject/mediation/README.md).

| You want to know | Go to |
|---|---|
| what a test puts in the place of Pub/Sub and the endpoint | [What replaces what](#what-replaces-what), [Three stand-ins for the endpoint](#three-stand-ins-for-the-endpoint) |
| what counts as a duplicate, and when it is sent again | [Duplicates, and what stops them](#duplicates-and-what-stops-them) |
| what each spec tests | [The specs](#the-specs) |
| how to watch it live | [Run it on your laptop](#run-it-on-your-laptop) |
| what not to break | [Behaviour pinned by the tests](#behaviour-pinned-by-the-tests) |
| how it did under load | [StressTests](#stresstests) |

```bash
# every spec
sbt test
# one of them
sbt "testOnly mediation.StateAndTimerSpec"
# the pipeline itself, live, for 30 seconds
sbt "runMain com.db.myproject.mediation.testing.MediationServiceLocal"
```

> Java 17: `build.sbt` forks the tests and `run`, and hands them the `--add-opens` that Kryo and Beam need. In IntelliJ, the run
> configurations of [.run](../../../../.run) carry the same flags.

## What replaces what

The pipeline is the same everywhere. Only its two ends change.

![Four rows with the same MediationService in the middle. On Dataflow it sits between Pub/Sub and the notification hub. In the specs, between a TestStream and a fake client. In the job spec and in the local run, the real Akka client calls a mock server](../../../../docs/assets/diagrams/what-replaces-what.svg)

| | Dataflow | Specs | Local run |
|---|---|---|---|
| the clock of the TTL | processing time of the workers | `TestStream.advanceProcessingTime(...)` | the clock of your laptop |
| historical_notifications | Avro files in GCS | `sc.parallelize(...)` | - |
| toxic notifications | `gs://<gcs-bucket>/toxic/` | a temp directory | `target/mediation-local/toxic/` |

These are the seams that make it possible:

- [MediationService.mediate](../../../main/scala/com.db.myproject/mediation/MediationService.scala) is the pipeline without its sources and sinks: SCollections in, SCollections out.
- The [HttpClientFactory](../../../main/scala/com.db.myproject/mediation/http/clients/HttpClientFactory.scala) decides which client a worker builds.
- The config is a parameter, never a global. `withEndpoint(config, "http://127.0.0.1:8080/posts")` points one pipeline somewhere else.
- The TTL Timer follows the clock of the runner. A `TestStream` owns that clock, so a TTL of 3 days is over in one line.
- The retries have a `RetryPolicy`: 10 seconds apart on Dataflow, 10 milliseconds apart in a test.

## Duplicates, and what stops them

**A duplicate is a notification whose _idempotent_key_ was already sent.** Three things stand in its way:

| In the way of a duplicate | What it stops | How far it reaches |
|---|---|---|
| historical _SideInput_ (step 2.2) | what was sent before the launch | the first TTL after the launch |
| `distinctByKey` (step 3) | copies that arrive together: they disappear, with no `DUPLICATE` record | one pane |
| State & Timer (step 4) | a key that is in the State: it comes out as `DUPLICATE` | one key and window, until the TTL is over |

### The State and its TTL

**A notification costs one HTTP request per TTL**, however many times it arrives.

![Three notifications arrive every three seconds each, with a TTL of 10 seconds. Each one is sent, held back three times as a duplicate, and sent again once the Timer has cleared its State. The third one fails first, and is held back all the same](../../../../docs/assets/timelines/state-and-ttl.svg)

- A duplicate does not renew the TTL: the Timer counts from the notification that was sent.
- Each key has its own Timer.
- A KO keeps its key in the State too: nothing sends it again before the TTL is over.

### Windows and the State

**Beam keeps a State per key and window**, so the window decides how far the duplicate detection reaches.

![The same notification at seconds 7, 8 and 12. With the GlobalWindow it is sent once. With fixed windows of 10 seconds, twice. With sliding windows of 10 seconds every 5, three times](../../../../docs/assets/timelines/windows-and-state.svg)

- **GlobalWindow**: one State, and the TTL Timer is the only thing that clears it. This is what MediationService uses.
- **Fixed windows**: second 12 is in another window, with an empty State. The notification is sent again.
- **Sliding windows**: second 7 is in two windows, so a single notification is already sent twice.

`mediate` takes a `Windowing` only to try out the others.

## The specs

| Spec | The question it answers | With |
|------|---------------|------|
| [StateAndTimerSpec](#stateandtimerspec) | when is a key sent again? | `TestStream` + `FakeHttpClient` |
| [WindowingSpec](#windowingspec) | what does a window do to the State? | `TestStream` with event timestamps |
| [DuplicatesSpec](#duplicatesspec) | what is sent, held back and sent again, second by second? | `TestStream` + `FakeHttpClient` |
| [AsyncBehaviourSpec](#asyncbehaviourspec) | who waits for the responses, and what is retried? | `StateAsyncDoFnHarness` + `ManualHttpClient` |
| [AkkaHttpClientSpec](#akkahttpclientspec) | what does the real client make of a bad endpoint? | `MockNotificationServer` |
| [MediationPipelineSpec](#mediationpipelinespec) | where does each notification end up? | `TestStream` + `FakeHttpClient` |
| [MediationServiceJobSpec](#mediationservicejobspec) | does `main` work as it is launched? | Scio `JobTest` + `MockNotificationServer` |
| [MediationServiceLocalSpec](#mediationservicelocalspec) | does the local run work? | DirectRunner + `GenerateSequence` |
| [MediationServiceSpec](#mediationservicespec) | where it all started | `TestStream` + `FakeHttpClient` |

### StateAndTimerSpec

**Each key has its own State and its own TTL.** An initial load holds its key too, without a request.

![tx-1 is sent at second 0, held back at second 80 and sent again at second 130, as its TTL ended at 120. tx-2, sent at second 100, is still a duplicate at second 135. tx-3 comes as an initial load: it holds its key without a request, and is sent once its TTL is over](../../../../docs/assets/timelines/state-and-timer.svg)

- With `applyInitialLoad` off, an `INITIAL_LOAD_` notification is sent as any other.
- `Event.id` is optional: only the _idempotent_key_ counts.
- [StateAndTimerSpec](StateAndTimerSpec.scala) checks each case on its own. [DuplicatesSpec](DuplicatesSpec.scala) puts them on
  one clock.

A State & Timer test reads like the timeline it checks:

```scala
val http = FakeHttpScenario.create()
val stream = testStreamOf[MyEventRecord]
  .advanceWatermarkTo(new Instant(0))
  .addElements(quique)                                    // SENT, its TTL (120 seconds) starts
  .advanceProcessingTime(Duration.standardSeconds(121))   // the Timer fires and clears the State
  .addElements(quique)                                    // SENT again
  .advanceWatermarkToInfinity

runWithContext { sc =>
  outcomes(sc, stream, handler(http)) should containInAnyOrder(
    Seq(("unique_kcop-1", SENT), ("unique_kcop-1", SENT)))
}
// what the endpoint has really received
http.requestedKeys shouldBe Seq("unique_kcop-1", "unique_kcop-1")
```

### WindowingSpec

**A State ends with its window.** [WindowingSpec](WindowingSpec.scala) checks in which window each outcome comes out.

![The same notification at seconds 7, 8 and 12: 1 request with the GlobalWindow, 2 with fixed windows of 10 seconds, 3 with sliding windows of 10 seconds every 5](../../../../docs/assets/timelines/windows-and-state.svg)

- With the GlobalWindow, a copy that comes one hour later in event time is still a duplicate.
- With sliding windows, a single notification is already sent twice.

### DuplicatesSpec

**One request per key and TTL, second by second.** [DuplicatesSpec](DuplicatesSpec.scala) runs the whole `mediate`, and checks what
became of each notification at its second.

![24 notifications of 3 keys make 6 requests with a TTL of 10 seconds: each key is sent twice, 12 seconds apart, and its 3 copies in between are duplicates](../../../../docs/assets/timelines/state-and-ttl.svg)

- It repeats the seconds 7, 8 and 12 of [WindowingSpec](#windowingspec), and the three keys of [StateAndTimerSpec](#stateandtimerspec).

### AsyncBehaviourSpec

**`@ProcessElement` never waits for a response. `@FinishBundle` waits for all of them.** In [AsyncBehaviourSpec](AsyncBehaviourSpec.scala)
the test decides when each response arrives, and in which order.

![Three notifications of a bundle send their requests, and the three are in flight together. FinishBundle starts, two responses arrive and it still waits. The last one arrives, three SENT come out and the bundle ends](../../../../docs/assets/diagrams/spec-async-bundle.svg)

[StateAsyncDoFnHarness](support/StateAsyncDoFnHarness.scala) plays the runner. The bundles of the DirectRunner hold a single key, so they
never have two requests in flight.

**Only what the client throws is retried.** With `retry-notifications` on:

![A client that throws twice and then works ends as SENT after 3 attempts. One that always throws ends as KO after 3 attempts, with maxRetries 2. A request whose Future fails is a KO after 1 attempt](../../../../docs/assets/diagrams/spec-async-failures.svg)

### AkkaHttpClientSpec

**Only a 2xx with the expected JSON completes the Future.** [AkkaHttpClientSpec](AkkaHttpClientSpec.scala) runs the real client over real
sockets, and nothing leaves the machine.

![A 201 with the JSON completes the Future with the response and the notification. An error status, another JSON, an answer slower than completion-timeout or a closed endpoint fail the Future, and the DoFn emits a KO](../../../../docs/assets/diagrams/spec-akka-client.svg)

- 20 responses of 500 ms take less than 5 seconds: the requests are in flight together.
- 30 errors in a row do not exhaust a pool of 2 connections.
- Two clients in one JVM keep their own endpoints, and a closed client sends nothing.

### MediationPipelineSpec

**Each notification ends up in the right place.** [MediationPipelineSpec](MediationPipelineSpec.scala) runs the whole `mediate`, and checks
its three outputs.

![A TestStream with new notifications and a side input with historical ones go into mediate. New keys go to the fake client, one request per key and TTL. Every outcome goes to analytics, and invalid notifications to one toxic file per window](../../../../docs/assets/diagrams/spec-mediation-pipeline.svg)

- A slow endpoint loses no response, and a failing one does not stop the other notifications.
- After `expiringHistoricalTime`, the historical is not looked up any more.

### MediationServiceJobSpec

**5 notifications with 2 keys make 2 HTTP requests**, through `main` as it is launched. In
[MediationServiceJobSpec](MediationServiceJobSpec.scala), `JobTest` swaps `PubsubIO` for a `TestStream`: no Pubsub emulator.

![A TestStream with 5 notifications and 2 keys feeds MediationService.main, launched by JobTest. The real Akka client sends 2 requests to a mock server](../../../../docs/assets/diagrams/spec-job.svg)

### MediationServiceLocalSpec

**The [local run](#run-it-on-your-laptop) is tested too**, for 6 real seconds. [MediationServiceLocalSpec](MediationServiceLocalSpec.scala)
also checks that it draws its timeline.

![A generator makes 4 notifications per second with 2 keys. mediate runs for 6 real seconds, and the real Akka client sends 2 requests to a mock server](../../../../docs/assets/diagrams/spec-local.svg)

### MediationServiceSpec

**Where it all started**, e.g. [1 OK and 2 SENT_OR_DUPLICATED](../../../../.run/MediationServiceSpec.1%20OK%20and%202%20SENT_OR_DUPLICATED%20HTTP_RESPONSE%20should%20exist%20in%20the%20same%20stream.run.xml). [MediationServiceSpec](MediationServiceSpec.scala) also shows why the
historical goes through `distinctByKey`: without it, a repeated key fails the run with a `PipelineExecutionException`.

![The same notification three times gives 1 OK and 2 SENT_OR_DUPLICATED. A notification that the historical already has leaves nothing to send. A historical that has it twice, without distinctByKey, makes the run fail](../../../../docs/assets/diagrams/spec-mediation-service.svg)

## Three stand-ins for the endpoint

| | What it is | Good for |
|---|---|---|
| [FakeHttpScenario](support/FakeHttpClient.scala) | No HTTP at all. Scripted replies per _idempotent_key_, and the list of requests it got | Pipelines on the DirectRunner |
| [ManualHttpClient](support/FakeHttpClient.scala) | The test completes every response, whenever it wants | Order and timing of the async side |
| [MockNotificationServer](../../../main/scala/com.db.myproject/mediation/testing/MockNotificationServer.scala) | A real HTTP server in the JVM (the one of the JDK), on `127.0.0.1` | The real `AkkaHttpClient`, end to end, local runs |

**The fake client finds its test by an id.** Beam serializes the DoFn, so the client that sends the requests is never the object that the test
made. Both meet in a registry of the JVM ([FakeHttpClient.scala](support/FakeHttpClient.scala)):

![FakeHttpScenario holds the replies and the requests. Its factory carries only an id, and is serialized with the DoFn. The copy of the DoFn creates a FakeHttpClient, which finds the scenario by that id](../../../../docs/assets/diagrams/fake-http-client.svg)

```scala
// an endpoint that fails the first request of quique, and is slow for everybody else
val http = FakeHttpScenario.create()
  .reply("unique_kcop-1", FakeReply.AsyncFailure(), FakeReply.Ok())
  .defaultReply(FakeReply.Ok(delay = 200.millis))

// two requests in flight, answered in the order the test wants
val http = new ManualHttpClient
harness.process(tx1)
harness.process(tx2)
http.inFlight shouldBe Set("tx-1-1", "tx-2-2")
http.respond("tx-2-2")

// the real client against a real (local) server that is having a bad day
val server = MockNotificationServer.start(behaviour = MockNotificationServer.status(503, delayMillis = 200))
val client = new AkkaHttpClient(withEndpoint(testConfig, server.baseUrl))
```

## Run it on your laptop

[MediationServiceLocal](../../../main/scala/com.db.myproject/mediation/testing/MediationServiceLocal.scala) is the last row of [What replaces what](#what-replaces-what). A generator goes
round and round over 3 notifications, one per second, and the TTL is 10 seconds: [the same story](#the-state-and-its-ttl) as the tests,
live.

```bash
sbt "runMain com.db.myproject.mediation.testing.MediationServiceLocal"
```

```
15:44:21 >>> SENT      tx-0-1
15:44:23 >>> DUPLICATE tx-0-1
...
15:44:32 >>> SENT      tx-0-1        <- 10 seconds later the Timer has cleared its State
```

Change a window or a TTL, and look at what it does to the duplicates:

```bash
# the same notification in two windows, an endpoint that fails 1 out of 4 requests, and 1 invalid notification out of 7
sbt "runMain com.db.myproject.mediation.testing.MediationServiceLocal --window=sliding --http-error-every=4 --invalid-every=7"
```

To see a run as a timeline (its first minute, for up to 6 keys):

```bash
python3 scripts/doc/render_timelines.py target/mediation-local/outcomes.json
open target/mediation-local/outcomes.svg
```

| Argument | Default | |
|---|---|---|
| `--run-seconds` | 30 | the pipeline is cancelled after this time, 0 to run until Ctrl+C |
| `--rate` | 1 | notifications per second |
| `--unique-keys` | 3 | _idempotent_keys_ the generator cycles over |
| `--invalid-every` | 0 (never) | every n-th notification is invalid: toxic |
| `--ttl-seconds` | 10 | TTL of the State (`mediation.ttl-time`) |
| `--window` | global | global, fixed or sliding |
| `--window-seconds`, `--slide-seconds` | 10, 5 | size of the fixed or sliding window, and how often a sliding one starts |
| `--http-latency-ms` | 100 | how long the mock endpoint takes to answer |
| `--http-error-every` | 0 (never) | every n-th request gets a 500 |
| `--endpoint` | the mock endpoint | a real one, e.g. `https://jsonplaceholder.typicode.com/posts` |
| `--outcomes` | `target/mediation-local/outcomes.json` | what became of each notification, as JSON |
| `--toxic-dir` | `target/mediation-local/toxic/` | where the toxic notifications are written |

In IntelliJ: run configuration [MediationServiceLocal](../../../../.run/MediationServiceLocal.run.xml).

## Behaviour pinned by the tests

Worth knowing before changing any of it, each one has a test with its name on it:

- A request that fails (timeout, connection reset, HTTP 5xx...) comes out as `NHUB_KO`. Its key **stays in the State**: the same
  notification is a duplicate until the TTL is over.
- [ZIORetry](../../../main/scala/com.db.myproject/mediation/README.md#zioretry) only covers a client that throws while it builds the request.
- A duplicate does not renew the TTL.
- Invalid notifications never reach the State nor the endpoint. They are only written as toxic: a file per 30 second window, when the
  window is over.
- With fixed or sliding windows, everything downstream sees a notification once per window it belongs to.

## StressTests

Some "Stress testing" has been undertaken with Mock data sets (with different _idempotent_key_), peaking more than **+200K notifications /
min** with the current AkkaHttpClient config, forcing the application to scale up and keeping approximately **a million notifications**
saved as "ttl" State:

```
    akka {
      max-open-requests = 20000
      max-open-connection = 20000
      initial-timeout = 30
      completion-timeout = 60
      buffer = 20000
      throttle-requests = 1000
      throttle-per-second = 1
      throttle-burst = 1000
    }
```

The same Mock data sets have been used in all scenarios, with the e2 family of GCE machine types:

| Machine type | How it went |
|---|---|
| e2-highmem-4 | scaling was needed (`maxWorkers=3` was set up) |
| e2-standard-4 | good balance between scalability, latency and cost. No scaling: a bit of backlog delay, but bearable from the business perspective |
| e2-highcpu-4 | some OutOfMemory issues (restarting a worker). It did handle the load, but with the worst performance |
