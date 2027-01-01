# mediation-service

One Dataflow job sends notifications to an HTTP endpoint **without duplicates**. Beam State & Timers remember what was sent, so there
is no external cache to run.

![Pub/Sub feeds one Dataflow job. The job validates and keys each notification, its State and Timer DoFn holds back the keys it already knows, and its HTTP client posts the new ones to the endpoint. Invalid notifications go to Cloud Storage](../../../../../docs/assets/diagrams/mediation-architecture.svg)

| You want to know | Go to |
|---|---|
| why it replaced a microservice and its cache | [Introduction](#introduction), [ProblemStatement](#problemstatement), [DataFlow_Assessment](#dataflow_assessment) |
| how a notification travels | [Design](#design), [Modelling](#modelling), [Flow](#flow) |
| how State, Timer, Futures and HTTP client work together | [Implementation](#implementation) |
| what counts as a duplicate, and when it is sent again | [Duplicates, and what stops them](../../../../test/scala/mediation/TESTING.md#duplicates-and-what-stops-them) |
| how to test it, or run it on a laptop | [TESTING.md](../../../../test/scala/mediation/TESTING.md) |
| how it did under load, and what is next | [StressTests](#stresstests), [Conclusions](#conclusions), [Future work](#future-work), [Background](#background) |

The story, as a [Medium post](https://medium.com/@serna.alberto.eng/avoid-http-requests-duplicates-in-apache-beam-with-scio-a-custom-baseasyncdofn-and-state-and-2c7d63059ab3)
and as a [Beam Summit 2024 talk](https://www.youtube.com/watch?v=ae7Zi_U4S1A).

## Introduction

We must migrate an on premise microservice (mediation-service) application that:

- is implemented in Spring (living in Openshift).
- reads: records from Kafka.
- output: HTTP Requests to a notification hub endpoint.
- keeps state (historical results) in an In Memory Data Grid (IMDG) Hazelcast cluster (living in Openshift).
- scales horizontally increasing its number of PODs.

![On premises: mediation-service reads Kafka, asks a three-node Hazelcast cluster what was already sent, and calls the notification hub. A second microservice, hazelcast-manager, copies that state to a PVC and to Kafka](../../../../../docs/mediation/mediation_on_premises.png)

> NOTE: we do not have a Hazelcast Enterprise cluster due to extra cost avoidance. Thus, on top of the Hazelcast cluster we need an
> extra "storage logic layer", as PVC in Kubernetes or as decoupled topic layer in Kafka, to repopulate the state when a disaster
> recovery or maintenance restart in new regions comes about. This is managed by an additional hazelcast-manager microservice.

Could this design be simplified when migrating into GCP? could we use a distributed Big Data processing engine like Dataflow to
undertake massive Async HTTP Requests? what about keeping the state of these sent HTTP Requests to avoid duplicates?
Let's move on to the next section.

## ProblemStatement

Some of you may be familiar with
[mapWithState in SparkStreaming](https://www.databricks.com/blog/2016/02/01/faster-stateful-stream-processing-in-apache-spark-streaming.html),
keeping the state of elements among windows. Apache Beam has also a really cool and more powerful pattern called
[State and Timer (S & T)](https://beam.apache.org/blog/timely-processing/), widely used in the industry and with some interesting
underlying infrastructure when using the Dataflow runner. I would encourage you to go through some of the Beam Summit talks in the
[last section](#background) to figure it out.

This looks like a good fit... but:

- how would it be possible using a S & T through an Async ParDo? how would we attach a HTTP Client? how would it scale?
- how can we achieve this using SCIO Scala for Apache Beam?
- would this be cheaper than managing infrastructure, replicas, reloading historical notifications after a new node is up or shut
  down? which limitations are we facing with streaming, windowing and S & T when asynchronous HTTP calls are involved?

If you want to figure some of these questions out, you are in the right place.

## DataFlow_Assessment

Duplicated data in the "distributed/BigData" world is a reality, especially if your pipeline is using Kafka at some stage (rebalancing
still coming about), reprocessing old transactions by mistake from your origin (e.g: with a ChangeDataCapture from DB2), failed ACK in a
microservice when publishing into Pubsub, and so on. Sometimes it is okay to deal with them, but your pupils can get into proper
autofocus mode after some duplicated DEBIT or BILLS push notifications that are just popping up on your smartphone's screen, not cool at
all…

At some point in your pipeline you must drop the duplicated processed data or prevent them from being sent at least, but what about if
you have sent millions of notifications already? In addition, you need to face a high throughput of pushes to be delivered (end of the
month bills, black friday, holidays, etc) and low latency to be resolved before being sent… SOLUTION? You need to keep the state
externally or maybe internally…???

Internally you can easily face issues, such as out of memory headaches and keeping the state in distributed nodes, all can be
challenging. Vertical scalability is actually available in Dataflow Prime, but let's explore other options.

Externally you have some databases widely used in the distributed world like Cassandra, HBase (Bigtable), Cache (Redis, Memorystore), In
Memory Data Grid (IMDG Hazelcast), etc… Each of them has different pros and cons (not the purpose of this post), but the main drawback
on the cloud is, I am sure you can guess: COST. Furthermore, if you need to deploy Regional or Multi-Regional instances this cost will
proportionally increase.

Just give me the keywords, please:

- State?
- Time To Live (Timer)?
- Scalability?
- High throughput?
- Low latency look-ups?

S & T pattern might look like a good fit then!… let's get going 😎

## Design

- Based on a KV [State & Timer (S & T) pattern](https://beam.apache.org/blog/timely-processing/), but, what about achieving Async
  parallelism?
- [Why SCIO?](https://cloud.google.com/blog/products/data-analytics/developing-beam-pipelines-using-scala) It has
  [async DoFns](https://spotify.github.io/scio/releases/migrations/v0.8.0-Migration-Guide.html#async-dofns) to attach an HTTPS client for
  reaching an endpoint (e.g: [jsonplaceholder](https://jsonplaceholder.typicode.com/guide/)) and sending _MyEventRecord_, also known as
  _BusinessEventRecord_ (BER, if you come across this acronym, sorry, this is an open source adaptation of a real-world productive
  Dataflow application).
- The State holds what was sent, by _idempotent_key_ (a `BagState`). The Timer acts as its TTL (`mediation.ttl-time`, in seconds): a key is
  a duplicate until the Timer clears it.
- The GlobalWindow is a decision: a State ends with its window, so with any other one
  [the same notification is sent again](../../../../test/scala/mediation/TESTING.md#windows-and-the-state).

## Modelling

| What | Where |
|---|---|
| new and historical notifications | Avro: [MyEventRecord](avro/MyEventRecord.java) |
| HTTP request and response | [notification.model](notification/model) |
| _idempotent_key_ | `transactionId-customerId`: [MyEventRecordUtils](avro/MyEventRecordUtils.scala) |

Then, is there a way to keep the HTTP requests saved as S & T entries coming from a custom HTTP client? is this implemented? not
really…but, let's get our hands dirty!

## Flow

A notification is checked, keyed and compared with what was already sent before its HTTP request leaves. The numbers are the ones of the
`STEP` comments in [MediationService](MediationService.scala).

![Pub/Sub notifications are keyed and windowed, the invalid ones go to Cloud Storage, the ones that the historical already holds are dropped, and the State and Timer DoFn posts what is new to the HTTP endpoint and emits each response](../../../../../docs/assets/diagrams/pipeline-steps.svg)

1. Read **historical_notifications** from Cloud Storage (GCS), only with `--initial-load=true`.
2. Key the notifications by _idempotent_key_, in the GlobalWindow.
    - 2.1: Read **new_notifications** from Pub/Sub.
    - 2.2: Drop the **new_notifications** that are in the **historical_notifications**, a _SideInput_. It is looked up until the launch
      time plus the TTL.
    - 2.3: Write the invalid ones as toxic notifications in GCS. A valid one has a _transactionId_, a customer id and a notification id.
3. Apply the State & Timer. A notification stays in the State until the Timer expires (TTL). `distinctByKey` runs just before it, and
   keeps one notification per key and pane.
4. Send the notifications whose key is not in the State.
    - 4.1: `processElement` in [StateBaseAsyncDoFn.java](http/state/StateBaseAsyncDoFn.java) keeps the Future.
    - 4.2: [StateAsyncParDoWithHttpHandler.scala](http/StateAsyncParDoWithHttpHandler.scala) sends the HTTP request.
    - 4.3: `flush()` in [StateBaseAsyncDoFn.java](http/state/StateBaseAsyncDoFn.java) emits the responses that are back.
5. Emit each HTTP response along with its notification.
6. Save both in Pub/Sub, for analytics and as the next **historical_notifications**. `main` has this sink commented out.

> NOTE 1: make sure you can fit in all **historical_notifications** from GCS as SideInput in your workers, allocating enough memory.

> NOTE 2: a `unionAll` of the bounded "historical" (GCS) and the unbounded "fresh" (Pub/Sub) has been discarded, as it stalls the process.
> With a GroupByKey, the GlobalWindow and several triggers, only the first pane of Pub/Sub was emitted. Reloading the
> **historical_notifications** into Pub/Sub might be useful instead (OPTION 2, to be implemented): everything would be "unbounded", and S & T
> would apply to both.

<details>
<summary>The original design, with both options to load the historical notifications</summary>

![The original design: besides the current flow it shows OPTION 2, which replays the historical notifications through Pub/Sub, and the analytics topic that feeds the historical bucket](../../../../../docs/mediation/mediation_design.png)

Two things differ in the code of today: OPTION 2 is not implemented, and the back-off of the retry is fixed, not exponential.

</details>

## Implementation

### StateBaseAsyncDoFn

Each class adds one thing, and the HTTP client is yours to choose.

![StateAsyncParDoWithHttpHandler extends StateScalaAsyncDoFn, which extends StateBaseAsyncDoFn, which extends Scio's DoFnWithResource. The handler gets its HTTP client from an HttpClientFactory](../../../../../docs/assets/diagrams/async-dofn-classes.svg)

| Class | What it adds |
|---|---|
| [StateBaseAsyncDoFn](http/state/StateBaseAsyncDoFn.java) | The Beam lifecycle: State, Timer, bundles and flush. It comes from Scio's [BaseAsyncDoFn](https://github.com/spotify/scio/blob/main/scio-core/src/main/java/com/spotify/scio/transforms/BaseAsyncDoFn.java), plus a `BagState` (buffer) and a `Timer` (ttl) |
| [StateScalaAsyncDoFn](http/state/StateScalaAsyncDoFn.scala) | Scala Futures: `@FinishBundle` waits for all of them, even after one has failed |
| [StateAsyncParDoWithHttpHandler](http/StateAsyncParDoWithHttpHandler.scala) | The decisions: what a duplicate is, the TTL, the retry and the KO |

To send another kind of request, extend `StateScalaAsyncDoFn` and take your own decisions: its abstract methods are the list of them.

### What lives where

A worker has two memories. Dataflow keeps the State and the Timer, **per key and window**. The DoFn keeps the Futures and their results,
**per bundle**.

![On a Dataflow worker, ProcessElement reads and writes the State and Timer, kept per key and window, and calls the HTTP client, shared by every key. The Futures and their results stay in memory for one bundle, until the flush](../../../../../docs/assets/diagrams/state-timer-runtime.svg)

- **State and Timer** outlive the worker, and Dataflow processes the messages of a key
  [serially](https://cloud.google.com/dataflow/docs/guides/troubleshoot-bottlenecks). Two copies of a notification never race.
- **Futures and results** do not outlive the bundle, so `@FinishBundle` blocks until every response is back.
- **The HTTP client** is created once per worker, and every key shares its connections.

There are two ways into the State. A notification gets in when it is sent, or when it comes as an initial load: an `Event.id` that starts
with `INITIAL_LOAD_` goes in without a request (`initialLoad`).

> LIMIT: the State holds back a repeated notification, not a repeated bundle. When Dataflow retries a bundle, a request that had already
> left [can leave again](https://cloud.google.com/dataflow/docs/concepts/exactly-once). Only an idempotent endpoint closes that gap.

### One notification, step by step

![A new key goes into the State and its request leaves without waiting. The same key inside the TTL is a duplicate and sends nothing. The response comes out with a later element or at FinishBundle. When the TTL is over the Timer clears the key](../../../../../docs/assets/diagrams/notification-sequence.svg)

- `@ProcessElement` does not wait for the response (steps 1 to 4). Many requests of a bundle are in flight at the same time.
- A response comes out with the timestamp and the window of its own notification, not the ones of the element that flushes it (step 11).
- A failed request comes out as `NHUB_KO`, and its key stays in the State.

SCIO provides some options to deal with similar "caching" scenarios: `BaseAsyncLookupDoFn` has a type parameter for the
[cache implementation](https://spotify.github.io/scio/releases/migrations/v0.8.0-Migration-Guide.html#async-dofns), plugging in whatever
cache supplier you want, e.g. a `com.google.common.cache.Cache` that handles the TTL. A concern here would be the scalability: the cache
lives in the memory of each worker, so the vertical autoscaling of Dataflow might come into place to tackle ingestion peaks. Bringing
S & T to SCIO has been discussed as a potential enhancement in [spotify/scio#5055](https://github.com/spotify/scio/issues/5055).

### HTTPClient

"Bring your own HTTP Client", like akka or zio in [clients](http/clients):

1. Implement [AbstractHttpClient](http/clients/AbstractHttpClient.scala): it returns a `Future`.
2. Implement the [HttpClientFactory](http/clients/HttpClientFactory.scala) that builds it on each worker. Beam serializes the DoFn, so
   the factory travels and the client does not.
3. Add it to `HttpClientFactory.fromConfig`, or hand it over to the DoFn:

```scala
// the client of mediation.http-client-type
new StateAsyncParDoWithHttpHandler(mediationConfig, applyInitialLoad = true)
// yours, or a fake one in a test
new StateAsyncParDoWithHttpHandler(mediationConfig, applyInitialLoad = true, yourHttpClientFactory)
```

#### AkkaHttpClient

[AkkaHttpClient](http/clients/akka/AkkaHttpClient.scala) is the default one. It follows the
[client side of Akka HTTP](https://doc.akka.io/docs/akka-http/current/client-side/index.html), and any status other than 2xx is a failed
request.

> LIMIT: `akka.throttle-*` and `akka.buffer` act on a stream of one request, so they do not limit the rate of a worker.

### ZIORetry

[ZIO retry](https://zio.dev/reference/schedule/retrying/) avoids Dead Letter Queuing or Retry topic patterns, as it retries inside the
process. With `mediation.retry-notifications = true` (the default), `sendPushWithRetryZio` in
[StateAsyncParDoWithHttpHandler](http/StateAsyncParDoWithHttpHandler.scala) calls the client again when it throws: 3 more times, 10 seconds
apart (`RetryPolicy`).

> LIMIT: it covers a client that throws while it builds the request. Once the request has left, a failed `Future` is not retried. The
> back-off is spent inside `@ProcessElement`, and holds the bundle meanwhile.

## Testing

Everything runs on your laptop with the DirectRunner: no GCP project, no internet, and nobody waits for a TTL.

```bash
# every spec
sbt test
# the pipeline itself, live, for 30 seconds
sbt "runMain com.db.myproject.mediation.testing.MediationServiceLocal"
```

[TESTING.md](../../../../test/scala/mediation/TESTING.md) has the rest:

| | |
|---|---|
| [Duplicates, and what stops them](../../../../test/scala/mediation/TESTING.md#duplicates-and-what-stops-them) | the TTL and the windows, second by second |
| [The specs](../../../../test/scala/mediation/TESTING.md#the-specs) | a figure for each one |
| [Run it on your laptop](../../../../test/scala/mediation/TESTING.md#run-it-on-your-laptop) | the arguments of the local run |
| [Behaviour pinned by the tests](../../../../test/scala/mediation/TESTING.md#behaviour-pinned-by-the-tests) | worth knowing before changing any of it |

### StressTests

More than **+200K notifications / min**, with approximately **a million notifications** saved as "ttl" State:
[config and machine types](../../../../test/scala/mediation/TESTING.md#stresstests).

## Conclusions

A [similar application](https://github.com/albertols/scio-db/blob/cleanup-for-medium/src/main/scala/com.db.myproject/mediation/MediationService.scala)
has successfully been deployed on Dataflow in a real-world productive end to end pipeline and replaced:

- A Spring microservice (on Openshift) that was reading notifications from Kafka and sending them to a HTTP endpoint.
- An entire multi-node Hazelcast cluster (on Openshift) that was acting as low latency IMDG storage layer for historical/sent
  notifications.
- An additional hazelcast-manager microservice (on Openshift) that was managing an extra "storage logic layer" for the sent notifications
  (realtime) and maintaining historical (in a Kubernetes PVC or Kafka topics) in case of disaster recovery, region swapping or Openshift
  maintenance.

By using a:

- New developed StateBaseAsyncDoFn.java integrated with a State & Timer pattern, bringing an alternative to keep the state instead of
  "bringing your own cache" (Guava).
- An abstraction to attach HTTP Clients, "bringing your own HTTP client".
- Some (optional) retry mechanism using ZIO.

Allowing:

- High throughput for notification processing and low latency for reading/writing notifications by applying the State and Timer pattern.
- Great horizontal scalability.
- High availability and robustness.
- Huge cost saving, in terms of applications to be maintained, avoiding expensive infrastructure, deployments and operations.

## Future work

There is a lot more to cover, so more posts might come about soon regarding:

- Loading historical_notifications within the State & Timer.
- Bringing more HTTP client options and comparing performance among them.
- More detailed stress tests.
- Future similar features in Beam or SCIO core?

Thanks for reading to the end and see you soon!

## Background

Here it comes, some inspiration and guidance for this project, coming mainly from previous Beam Summits:

- [Intro to State and Timer](https://www.youtube.com/watch?v=Q_v5Zsjuuzg) (Beam Summit 2019)
- [Great intro to SCIO Beam](https://github.com/iht/scio-scala-beam-summit) (Beam Summit 2021)
- [State and Timer](https://beamsummit.org/sessions/2023/too-big-to-fail-a-beam-pattern-for-enriching-a-stream-using-state-and-timers/)
  (Beam Summit 2023)
- [Unbreakable & Supercharged Beam Apps with Scala + ZIO](https://beamsummit.org/sessions/2023/unbreakable-supercharged-beam-apps-with-scala-zio/)
  (Beam Summit 2023)

By these Beam Summit contributors: [Kenneth Knowles](https://beamsummit.org/speakers/kenneth-knowles/),
[Reza Rokni](https://2021.beamsummit.org/speakers/reza-rokni/), [Israel Herraiz](https://github.com/iht),
[Tobias Kaymak](https://beamsummit.org/speakers/tobias-kaymak/), [Aris Vlasakakis](https://beamsummit.org/speakers/aris-vlasakakis/) and
[Sahil Khandwala](https://beamsummit.org/speakers/sahil-khandwala/).
