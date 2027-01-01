package com.db.myproject.mediation.testing

import com.db.myproject.mediation.notification.model.MyHttpRequest
import com.db.myproject.mediation.notification.model.MyHttpResponse
import com.db.myproject.mediation.notification.model.MyHttpResponse.NotificationResponse
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import org.slf4j.{Logger, LoggerFactory}
import spray.json._

import java.io.ByteArrayOutputStream
import java.net.{InetAddress, InetSocketAddress}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{ConcurrentLinkedQueue, ExecutorService, Executors, ThreadFactory}
import scala.collection.JavaConverters._
import scala.util.Try

/**
 * A notification endpoint that lives in this JVM: the local stand-in for https://jsonplaceholder.typicode.com/posts
 *
 * {{{
 *   POST /posts {"title": "...", "body": "...", "userId": 1}  =>  201 {"id": 101, "title": "...", "body": "...", "userId": 1}
 * }}}
 *
 * It is a real HTTP server (the one bundled in the JDK, no extra dependency), so the real HTTP client, its connection pool and its
 * JSON (un)marshalling are exercised. It keeps every request it receives, which is what a test wants to assert on: how many HTTP
 * requests were actually sent?
 *
 * {{{
 *   val server = MockNotificationServer.start()                      // free port, always 201
 *   val slowAndBroken = MockNotificationServer.start(behaviour = MockNotificationServer.status(500, delayMillis = 200))
 *   server.baseUrl                                                   // http://127.0.0.1:54321, for endpoint.full-url
 *   server.requests                                                  // what has been received so far
 *   server.close()
 * }}}
 */
final class MockNotificationServer private (
  server: HttpServer,
  executor: ExecutorService,
  received: ConcurrentLinkedQueue[MockNotificationServer.ReceivedRequest]
) extends AutoCloseable {

  val host: String = MockNotificationServer.HOST
  val port: Int = server.getAddress.getPort

  /** scheme://host:port, to be used as `mediation.endpoint.full-url` */
  val baseUrl: String = s"http://$host:$port"

  /** Every request received so far, in arrival order. */
  def requests: Seq[MockNotificationServer.ReceivedRequest] = received.asScala.toList

  def requestCount: Int = received.size

  override def close(): Unit = {
    server.stop(0)
    executor.shutdownNow()
  }
}

object MockNotificationServer {
  private val log: Logger = LoggerFactory getLogger getClass.getName
  val HOST = "127.0.0.1"
  val DEFAULT_PATH = "/posts"

  /** jsonplaceholder.typicode.com/posts answers 101 to every POST */
  val FIRST_ID = 101

  /**
   * @param sequence
   *   1 for the first request received by the server, 2 for the second...
   */
  final case class ReceivedRequest(sequence: Int, method: String, path: String, contentType: Option[String], body: String) {

    /** The body as the HTTP request of a notification, if it is one. */
    def notification: Option[MyHttpRequest.HttpRequest] =
      Try(body.parseJson.convertTo[MyHttpRequest.HttpRequest](MyHttpRequest.format)).toOption
  }

  final case class Reply(status: Int, body: String, delayMillis: Long = 0)

  /** What the server answers to each request. It runs in the server threads, one per request in flight. */
  type Behaviour = ReceivedRequest => Reply

  /** 201 and the notification back with an id, as jsonplaceholder does. 400 if the body is not a notification. */
  def created(delayMillis: Long = 0): Behaviour = request =>
    request.notification match {
      case Some(n) =>
        val response = NotificationResponse(FIRST_ID + request.sequence - 1, n.title, n.body, n.userId)
        Reply(201, response.toJson(MyHttpResponse.format).compactPrint, delayMillis)
      case None => Reply(400, """{"error":"not a notification"}""", delayMillis)
    }

  /** Always the same status, e.g. status(500) for an endpoint that is down. */
  def status(code: Int, body: String = """{"error":"mocked error"}""", delayMillis: Long = 0): Behaviour =
    _ => Reply(code, body, delayMillis)

  /**
   * @param port
   *   0 for any free port
   * @param path
   *   the only path that is served, anything else is a 404
   */
  def start(port: Int = 0, path: String = DEFAULT_PATH, behaviour: Behaviour = created()): MockNotificationServer = {
    val received = new ConcurrentLinkedQueue[ReceivedRequest]()
    val sequence = new AtomicInteger(0)
    val server = HttpServer.create(new InetSocketAddress(InetAddress.getByName(HOST), port), 0)
    // one thread per request in flight: a slow reply must not delay the others, that is the whole point of an async client
    val executor = Executors.newCachedThreadPool(new ThreadFactory {
      private val threadNumber = new AtomicInteger(0)
      override def newThread(r: Runnable): Thread = {
        val thread = new Thread(r, s"mock-notification-server-${threadNumber.incrementAndGet()}")
        thread.setDaemon(true)
        thread
      }
    })
    server.setExecutor(executor)
    server.createContext(
      path,
      new HttpHandler {
        override def handle(exchange: HttpExchange): Unit =
          try {
            val request = ReceivedRequest(
              sequence.incrementAndGet(),
              exchange.getRequestMethod,
              exchange.getRequestURI.getPath,
              Option(exchange.getRequestHeaders.getFirst("Content-Type")),
              new String(readFully(exchange), UTF_8)
            )
            received.add(request)
            val reply = behaviour(request)
            log.info(s"[mock-nhub] #${request.sequence} ${request.method} ${request.path} ${request.body} => ${reply.status}")
            if (reply.delayMillis > 0) Thread.sleep(reply.delayMillis)
            val bytes = reply.body.getBytes(UTF_8)
            exchange.getResponseHeaders.add("Content-Type", "application/json")
            exchange.sendResponseHeaders(reply.status, if (bytes.isEmpty) -1 else bytes.length.toLong)
            if (bytes.nonEmpty) exchange.getResponseBody.write(bytes)
          } catch {
            case _: InterruptedException => Thread.currentThread().interrupt() // the server is being closed
          } finally exchange.close()
      }
    )
    server.start()
    val mock = new MockNotificationServer(server, executor, received)
    log.info(s"[mock-nhub] listening on ${mock.baseUrl}$path")
    mock
  }

  private def readFully(exchange: HttpExchange): Array[Byte] = {
    val in = exchange.getRequestBody
    val out = new ByteArrayOutputStream()
    val buffer = new Array[Byte](4096)
    var read = in.read(buffer)
    while (read != -1) {
      out.write(buffer, 0, read)
      read = in.read(buffer)
    }
    out.toByteArray
  }
}
