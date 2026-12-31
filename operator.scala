import cats.effect.direct.*
import cats.effect.IO
import cats.effect.IOApp
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Supervisor
import cats.syntax.all.given
import cats.Eq
import dev.hnaderi.k8s.circe.*
import dev.hnaderi.k8s.client.apis.corev1.{ClusterPodAPI, ClusterServiceAPI, PodAPI, ServiceAPI}
import dev.hnaderi.k8s.client.apis.api_extensions.CustomResourceAPI
import dev.hnaderi.k8s.client.http4s.EmberKubernetesClient
import dev.hnaderi.k8s.client.http4s.KClient
import dev.hnaderi.k8s.client.{APIGroupAPI, ErrorResponse, ErrorStatus, HttpClient, WatchEvent, WatchEventType}
import dev.hnaderi.k8s.implicits.convertToOption
import dev.hnaderi.k8s.utils.*
import dev.hnaderi.yaml4s.SnakeYaml
import dev.hnaderi.yaml4s.YAML
import com.comcast.ip4s.{Host, Port, SocketAddress}
import fs2.Stream
import fs2.concurrent.Channel
import fs2.io.file.{Files, Path}
import fs2.io.net.Network
import fs2.text
import io.circe.Json
import io.k8s.api.core.v1.Container
import io.k8s.api.core.v1.ContainerPort
import io.k8s.api.core.v1.EmptyDirVolumeSource
import io.k8s.api.core.v1.EnvVar
import io.k8s.api.core.v1.PersistentVolumeClaimVolumeSource
import io.k8s.api.core.v1.Pod
import io.k8s.api.core.v1.PodSpec
import io.k8s.api.core.v1.ResourceRequirements
import io.k8s.api.core.v1.Service
import io.k8s.api.core.v1.ServicePort
import io.k8s.api.core.v1.ServiceSpec
import io.k8s.api.core.v1.Volume
import io.k8s.api.core.v1.VolumeMount
import io.k8s.apimachinery.pkg.util.intstr.IntOrString
import io.k8s.apiextensions_apiserver.pkg.apis.apiextensions.v1.CustomResourceDefinition
import io.k8s.apimachinery.pkg.api.resource.Quantity
import io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta
import io.k8s.apimachinery.pkg.apis.meta.v1.OwnerReference
import org.http4s.circe.*
import org.http4s.ember.client.EmberClientBuilder
import org.legogroup.woof.{given, *}

import scala.concurrent.duration.Duration
import scala.concurrent.duration.DurationInt

object OperatorApp extends IOApp.Simple:

  given Filter = Filter.atLeastLevel(LogLevel.Debug)
  given Printer = NoColorPrinter()

  def run: IO[Unit] =
    val emberConfig = EmberClientBuilder.default[IO].withIdleConnectionTime(Duration.Inf)
    val client = EmberKubernetesClient[IO](emberConfig).defaultConfig[Json]
    client.use { k8sClient =>
      DefaultLogger.makeIo(Output.fromConsole[IO]).flatMap { logger =>
        operatorLogic(k8sClient, logger)
      }
    }

  def operatorLogic(client: KClient[IO], logger: Logger[IO]): IO[Unit] =
    given Logger[IO] = logger
    Supervisor[IO].use { supervisor =>
      async[IO]:
        registerCustomResource(client).await
        val namespace = sys.env.get("WATCH_NAMESPACE")
        val registry = ProcessorRegistry(supervisor, client, namespace.getOrElse("default"))
        val torrentEvents = watchStream:
          namespace match
            case Some(ns) => new TorrentAPI(ns).list().listen(client)
            case None    => TorrentClusterAPI.list().listen(client)
        val podEvents = watchStream:
          namespace match
            case Some(ns) => PodAPI(ns).list().listen(client)
            case None    => ClusterPodAPI.list().listen(client)
        val ops = OperatorTorrentOps(client, namespace.getOrElse("default"), registry)
        val httpServer = TransmissionServer.stream(ops, 9091)

        val torrentEventStream = torrentEvents.evalMap:
          case WatchEvent(WatchEventType.ADDED | WatchEventType.MODIFIED, torrent) =>
            if torrent.metadata.deletionTimestamp.isDefined then
              registry.getForId(torrent.metadata.name.getOrElse("")).flatMap(
                _.send(TorrentEvent.TorrentDeleted(torrent)).void
              )
            else
              registry.getForId(torrent.metadata.name.getOrElse("")).flatMap(
                _.send(TorrentEvent.TorrentUpserted(torrent)).void
              )
          case _ => IO.unit

        val podEventStream = podEvents.evalMap:
          case WatchEvent(WatchEventType.ADDED | WatchEventType.MODIFIED, pod) =>
            val isTorrentPod = pod.metadata.exists(_.labels.exists(_.get("app").contains("torrentdam")))
            if isTorrentPod then
              val crName = pod.metadata.flatMap(_.labels).flatMap(_.get("torrent"))
              val podName = pod.metadata.flatMap(_.name).getOrElse("")
              val phase = pod.status.flatMap(_.phase).getOrElse("Unknown")
              crName match
                case Some(c) =>
                  registry.getForId(c).flatMap(_.send(TorrentEvent.PodStatusUpdated(podName, phase)).void)
                case None => IO.unit
            else IO.unit
          case _ => IO.unit

        torrentEventStream
          .merge(podEventStream)
          .merge(httpServer)
          .compile
          .drain
          .await
    }

  def watchStream[A](stream: => Stream[IO, A])(using logger: Logger[IO]): Stream[IO, A] =
    Stream.eval(Logger[IO].info("Starting watch stream")).flatMap(_ => stream) ++
      Stream
        .eval(Logger[IO].warn("Watch stream ended, reconnecting in 5 seconds") >> IO.sleep(5.seconds))
        .flatMap(_ =>
          Stream.eval(Logger[IO].info("Reconnecting to watch stream"))
            .flatMap(_ => stream.attempt)
            .evalMap:
              case Right(a) => IO.pure(a.some)
              case Left(e)  => Logger[IO].error(s"Watch stream error: ${e.getMessage}").as(Option.empty[A])
            .unNone
        )
        .repeat

  def registerCustomResource(client: KClient[IO])(using logger: Logger[IO]): IO[Unit] = async[IO]:
    import dev.hnaderi.k8s.manifest.yamlReader
    try
      CustomResourceAPI.get("torrents.torrentdam.github.com").send(client).await
      Logger[IO].info("CRD exists").await
    catch
      case ErrorResponse(error = ErrorStatus.NotFound) =>
        val crdString = Files[IO].readUtf8(Path("crd.yaml")).compile.foldMonoid.await
        val crdYaml = IO.fromEither(SnakeYaml.parse[YAML](crdString)).await
        val crd = IO.fromEither(crdYaml.decodeTo[CustomResourceDefinition].left.map(msg => Throwable(msg))).await
        CustomResourceAPI.create(crd).send(client).await
        Logger[IO].info("CRD created").await
      case e =>
        Logger[IO].error(s"Failed to register CRD: ${e.getMessage}").await
        throw e

end OperatorApp

case class TorrentSpec(
  infoHash: String,
  pvcName: String,
  dhtNode: String,
  name: String,
  downloadPath: Option[String] = None,
  labels: List[String] = Nil
)

object TorrentSpec {
  given Encoder[TorrentSpec] = new Encoder[TorrentSpec] {
    def apply[T: Builder](o: TorrentSpec): T =
      val obj = ObjectWriter[T]()
      obj
        .write("infoHash", o.infoHash)
        .write("pvcName", o.pvcName)
        .write("dhtNode", o.dhtNode)
        .write("name", o.name)
        .write("downloadPath", o.downloadPath)
        .write("labels", o.labels)
        .build
  }

  given Decoder[TorrentSpec] = new Decoder[TorrentSpec] {
    def apply[T: Reader](t: T): Either[String, TorrentSpec] =
      for
        obj <- ObjectReader(t)
        infoHash <- obj.read[String]("infoHash")
        pvcName <- obj.read[String]("pvcName")
        dhtNode <- obj.read[String]("dhtNode")
        name <- obj.read[String]("name")
      yield
        val downloadPath = obj.read[String]("downloadPath").toOption
        val labels = obj.read[Seq[String]]("labels").toOption.getOrElse(Nil).toList
        TorrentSpec(infoHash, pvcName, dhtNode, name, downloadPath, labels)
  }
}

case class TorrentStatus(
  phase: String,
  podName: Option[String] = None
)

object TorrentStatus {
  given Encoder[TorrentStatus] = new Encoder[TorrentStatus] {
    def apply[T: Builder](o: TorrentStatus): T =
      val obj = ObjectWriter[T]()
      obj
        .write("phase", o.phase)
        .write("podName", o.podName)
        .build
  }

  given Decoder[TorrentStatus] = new Decoder[TorrentStatus] {
    def apply[T: Reader](t: T): Either[String, TorrentStatus] =
      for
        obj <- ObjectReader(t)
        phase <- obj.read[String]("phase")
      yield
        val podName = obj.read[String]("podName").toOption
        TorrentStatus(phase, podName)
  }
}

case class Torrent(
  spec: TorrentSpec,
  metadata: ObjectMeta,
  status: Option[TorrentStatus] = None
)

object Torrent {
  given Eq[Torrent] = Eq.fromUniversalEquals

  given Encoder[Torrent] = new Encoder[Torrent] {
    def apply[T: Builder](o: Torrent): T =
      val obj = ObjectWriter[T]()
      obj
        .write("kind", "Torrent")
        .write("apiVersion", "torrentdam.github.com/v1")
        .write("spec", o.spec)
        .write("metadata", o.metadata)
        .write("status", o.status)
        .build
  }

  given Decoder[Torrent] = new Decoder[Torrent] {
    def apply[T: Reader](t: T): Either[String, Torrent] =
      for
        obj <- ObjectReader(t)
        spec <- obj.read[TorrentSpec]("spec")
        metadata <- obj.read[ObjectMeta]("metadata")
      yield
        val status = obj.read[TorrentStatus]("status").toOption
        Torrent(spec, metadata, status)
  }
}

enum TorrentEvent:
  case TorrentUpserted(torrent: Torrent)
  case TorrentDeleted(torrent: Torrent)
  case PodStatusUpdated(podName: String, phase: String)

enum DownloadEvent:
  case MetadataReceived(name: String, pieceLength: Long, totalPieces: Long, totalSize: Long)
  case PieceDownloaded(index: Long)

case class DownloadState(
    name: Option[String] = None,
    pieceLength: Long = 0,
    totalPieces: Long = 0,
    totalSize: Long = 0,
    downloadedPieces: Long = 0,
    windowStartMillis: Long = 0,
    windowStartBytes: Long = 0,
    lastPieceMillis: Long = 0
):
  def downloadedBytes: Long = downloadedPieces * pieceLength
  def leftUntilDone: Long = math.max(0, totalSize - downloadedBytes)
  def isFinished: Boolean = totalPieces > 0 && downloadedPieces >= totalPieces

  // Sliding 1-minute window rate in bytes/sec.
  // Returns 0 if no piece arrived in the last minute (stalled) or
  // if the window hasn't accumulated enough data yet.
  def downloadRate(nowMillis: Long): Long =
    if lastPieceMillis <= 0 || nowMillis - lastPieceMillis > 60000 then 0
    else
      val elapsed = nowMillis - windowStartMillis
      if elapsed < 5000 then 0
      else (downloadedBytes - windowStartBytes) * 1000 / elapsed

  // Call when a piece is downloaded. Resets the window if it has grown
  // stale (> 2min) so old data doesn't skew the rate.
  def recordPiece(nowMillis: Long, newDownloadedPieces: Long): DownloadState =
    val newBytes = newDownloadedPieces * pieceLength
    if windowStartMillis <= 0 || nowMillis - windowStartMillis > 120000 then
      copy(
        downloadedPieces = newDownloadedPieces,
        windowStartMillis = nowMillis,
        windowStartBytes = downloadedBytes,
        lastPieceMillis = nowMillis
      )
    else
      copy(
        downloadedPieces = newDownloadedPieces,
        lastPieceMillis = nowMillis
      )

case class ProcessorState(
    torrent: Option[Torrent] = None,
    deleting: Boolean = false
)

case class TorrentList(
  items: Seq[Torrent]
)

object TorrentList {
  given Decoder[TorrentList] = new Decoder[TorrentList] {
    def apply[T: Reader](t: T): Either[String, TorrentList] =
      for
        obj <- ObjectReader(t)
        items <- obj.read[Seq[Torrent]]("items")
      yield TorrentList(items)
  }
}

object TorrentAPIGroup extends APIGroupAPI("/apis/torrentdam.github.com/v1")

object TorrentAPI
    extends TorrentAPIGroup.NamespacedResourceAPI[
      Torrent,
      TorrentList
    ]("torrents")

class TorrentAPI(val namespace: String = "default") extends TorrentAPI.NamespacedAPIBuilders
object TorrentClusterAPI extends TorrentAPI.ClusterwideAPIBuilders

class Processor(val channel: Channel[IO, TorrentEvent], client: KClient[IO], supervisor: Supervisor[IO], key: String, namespace: String)(using logger: Logger[IO]):

  private val finalizerName = "torrentdam.github.com/pvc-cleanup"
  private val podName = s"torrentdam-torrent-${key.take(10)}"
  private val serviceName = podName
  private val dnsName = s"$serviceName.$namespace.svc.cluster.local"
  val downloadState: Ref[IO, DownloadState] = Ref.unsafe(DownloadState())

  def run: IO[Unit] =
    val listener = startEventsListener
    listener.background.surround {
      channel.stream
        .evalFold(ProcessorState())((state, event) => handle(event, state, channel))
        .compile
        .drain
    }

  private def handle(event: TorrentEvent, state: ProcessorState, ch: Channel[IO, TorrentEvent]): IO[ProcessorState] = async[IO]:
    event match
      case TorrentEvent.TorrentUpserted(t) =>
        reconcile(t).await
        state.copy(torrent = t.some)
      case TorrentEvent.TorrentDeleted(t) =>
        onTorrentDeletion(t).await
        ch.close.void.await
        state.copy(deleting = true)
      case TorrentEvent.PodStatusUpdated(podName, phase) =>
        state match
          case ProcessorState(torrent = Some(t), deleting = false) =>
            updateStatus(t, podName, phase).await
            state
          case _ =>
            state

  private def reconcile(resource: Torrent): IO[Unit] = async[IO]:
    val crName = resource.metadata.name.getOrElse("")
    val podAPI = PodAPI(namespace)
    val desired = getPod(resource)
    val currentPods = podAPI.list().send(client).await
    val currentPod = currentPods.items.find(pod => pod.metadata.exists(_.name == Some(podName)))
    currentPod match
      case Some(_) =>
        Logger[IO].debug(s"Pod $podName already exists for torrent $crName").await
      case None =>
        podAPI.create(desired).send(client).await
        Logger[IO].info(s"Created pod $podName for torrent $crName").await
    ensureService(resource).await
    ensureFinalizer(resource).await

  private def onTorrentDeletion(resource: Torrent): IO[Unit] = async[IO]:
    val crName = resource.metadata.name.getOrElse("")
    val name = resource.spec.name
    deleteTorrentPod(resource).await
    deleteTorrentService(resource).await
    resource.spec.downloadPath match
      case Some(downloadPath) if downloadPath.nonEmpty =>
        Logger[IO].info(s"Cleaning up PVC path /data/$downloadPath/$name for torrent $crName").await
        waitForTorrentPodTermination(resource).await
        val target = Path("/data") / downloadPath / name
        Files[IO].exists(target).flatMap(exists =>
          if exists then Files[IO].deleteRecursively(target)
          else Logger[IO].debug(s"$target already gone")
        ).await
        Logger[IO].info(s"Deleted $target for torrent $crName").await
        removeFinalizer(resource).await
        Logger[IO].info(s"Cleanup complete, finalizer removed for torrent $crName").await
      case _ =>
        removeFinalizer(resource).await

  private def startEventsListener: IO[Unit] = async[IO]:
    supervisor.supervise(
      Logger[IO].info(s"Connecting to events stream for $key at $dnsName:9000") *>
        connectToEvents()
    ).void.await

  private def connectToEvents(): IO[Unit] = async[IO]:
    Host.fromString(dnsName) match
      case Some(host) =>
        val address = SocketAddress(host, Port.fromInt(9000).getOrElse(sys.error("invalid port")))
        def attempt(n: Int): IO[Unit] = async[IO]:
          if n >= 60 then
            Logger[IO].error(s"Events stream for $key failed after 5 min of retries, giving up").await
          else
            Network[IO].client(address).use { socket =>
              socket.reads
                .through(fs2.text.utf8.decode)
                .through(fs2.text.lines)
                .evalMap { line =>
                  parseEvent(line) match
                    case Some(event) =>
                      Logger[IO].debug(s"[$key] Event: $line") *>
                        applyEvent(event)
                    case None =>
                      Logger[IO].warn(s"[$key] Unparseable event: $line")
                }
                .compile
                .drain
            }.handleErrorWith(e =>
              Logger[IO].debug(s"Events stream connection attempt ${n + 1} failed for $key: ${e.getMessage}, retrying in 5s") *>
                IO.sleep(5.seconds) *> attempt(n + 1)
            ).await
        attempt(0).await
      case None =>
        Logger[IO].error(s"Invalid DNS name for $key: $dnsName").await

  private def parseEvent(line: String): Option[DownloadEvent] =
    io.circe.parser.parse(line).toOption.flatMap { json =>
      val tpe = json.hcursor.get[String]("type").getOrElse("")
      val payload = json.hcursor.downField("payload")
      tpe match
        case "TorrentMetadata" =>
          for
            name <- payload.get[String]("name").toOption
            pieceLength <- payload.get[Long]("pieceLength").toOption
            totalPieces <- payload.get[Long]("totalPieces").toOption
            totalSize <- payload.get[Long]("totalSize").toOption
          yield DownloadEvent.MetadataReceived(name, pieceLength, totalPieces, totalSize)
        case "PieceDownloaded" =>
          payload.get[Long]("index").toOption.map(DownloadEvent.PieceDownloaded.apply)
        case _ => None
    }

  private def applyEvent(event: DownloadEvent): IO[Unit] = event match
    case DownloadEvent.MetadataReceived(name, pieceLength, totalPieces, totalSize) =>
      val now = System.currentTimeMillis()
      downloadState.set(DownloadState(
        name = name.some,
        pieceLength = pieceLength,
        totalPieces = totalPieces,
        totalSize = totalSize,
        windowStartMillis = now,
        lastPieceMillis = now
      ))
    case DownloadEvent.PieceDownloaded(index) =>
      val now = System.currentTimeMillis()
      downloadState.update(ds =>
        ds.recordPiece(now, math.max(ds.downloadedPieces, index + 1))
      )

  private def ensureService(resource: Torrent): IO[Unit] = async[IO]:
    val serviceName = serviceNameFor(resource)
    val serviceAPI = ServiceAPI(namespace)
    try
      serviceAPI.get(serviceName).send(client).await
      Logger[IO].debug(s"Service $serviceName already exists").await
    catch
      case ErrorResponse(error = ErrorStatus.NotFound) =>
        serviceAPI.create(getService(resource)).send(client).await
        Logger[IO].info(s"Created service $serviceName for torrent ${resource.metadata.name.getOrElse("")}").await

  private def deleteTorrentService(resource: Torrent): IO[Unit] = async[IO]:
    val serviceName = serviceNameFor(resource)
    val serviceAPI = ServiceAPI(namespace)
    try
      serviceAPI.delete(serviceName).send(client).void.await
      Logger[IO].info(s"Deleted torrent service $serviceName").await
    catch
      case ErrorResponse(error = ErrorStatus.NotFound) =>
        Logger[IO].debug(s"Torrent service $serviceName already gone").await

  private def serviceNameFor(resource: Torrent): String =
    podNameFor(resource)

  private def getService(resource: Torrent): Service =
    Service(
      metadata = ObjectMeta(
        name = serviceNameFor(resource).some,
        namespace = namespace.some,
        labels = Map(
          "app" -> "torrentdam",
          "torrent" -> resource.metadata.name.getOrElse("")
        ).some,
        ownerReferences = Seq(
          OwnerReference(
            apiVersion = "torrentdam.github.com/v1",
            kind = "Torrent",
            name = resource.metadata.name.getOrElse(""),
            uid = resource.metadata.uid.getOrElse(""),
            controller = true.some,
            blockOwnerDeletion = true.some
          )
        ).some
      ).some,
      spec = ServiceSpec(
        `type` = "ClusterIP".some,
        selector = Map(
          "app" -> "torrentdam",
          "torrent" -> resource.metadata.name.getOrElse("")
        ).some,
        ports = Seq(
          ServicePort(
            port = 9000,
            name = "events".some,
            targetPort = IntOrString(9000).some
          )
        ).some
      ).some
    )

  private def deleteTorrentPod(resource: Torrent): IO[Unit] = async[IO]:
    val podName = podNameFor(resource)
    val podAPI = PodAPI(namespace)
    try
      podAPI.delete(podName).send(client).void.await
      Logger[IO].info(s"Deleted torrent pod $podName").await
    catch
      case ErrorResponse(error = ErrorStatus.NotFound) =>
        Logger[IO].debug(s"Torrent pod $podName already gone").await

  private def waitForTorrentPodTermination(resource: Torrent): IO[Unit] = async[IO]:
    val podName = podNameFor(resource)
    val podAPI = PodAPI(namespace)
    def attempt(n: Int): IO[Unit] = async[IO]:
      if n >= 120 then
        Logger[IO].warn(s"Torrent pod $podName still present after 10 min, proceeding with cleanup").await
      else
        podAPI.get(podName).send(client).attempt.flatMap:
          case Right(pod) =>
            val phase = pod.status.flatMap(_.phase).getOrElse("Unknown")
            phase match
              case "Succeeded" | "Failed" => IO.unit
              case _ =>
                Logger[IO].debug(s"Waiting for torrent pod $podName to terminate (phase=$phase)") *>
                  IO.sleep(5.seconds) *> attempt(n + 1)
          case Left(ErrorResponse(error = ErrorStatus.NotFound)) => IO.unit
          case Left(e) =>
            Logger[IO].error(s"Failed to get torrent pod $podName: ${e.getMessage}") *>
              IO.sleep(5.seconds) *> attempt(n + 1)
        .await
    attempt(0).await

  private def ensureFinalizer(resource: Torrent): IO[Unit] = async[IO]:
    val crName = resource.metadata.name.getOrElse("")
    val hasFinalizer = resource.metadata.finalizers.exists(_.contains(finalizerName))
    val needsFinalizer = resource.spec.downloadPath.exists(_.nonEmpty)
    if needsFinalizer && !hasFinalizer then
      val torrentAPI = TorrentAPI(namespace)
      val updated = resource.copy(metadata = resource.metadata.addFinalizers(finalizerName))
      torrentAPI.replace(crName, updated).send(client).void.await
      Logger[IO].info(s"Added finalizer to torrent $crName").await

  private def removeFinalizer(resource: Torrent): IO[Unit] = async[IO]:
    val crName = resource.metadata.name.getOrElse("")
    val torrentAPI = TorrentAPI(namespace)
    val finalizers = resource.metadata.finalizers.getOrElse(Nil).filterNot(_ == finalizerName)
    val updated = resource.copy(metadata = resource.metadata.withFinalizers(finalizers))
    torrentAPI.replace(crName, updated).send(client).void.await

  private def updateStatus(resource: Torrent, podName: String, phase: String): IO[Unit] =
    async[IO]:
      val crName = resource.metadata.name.getOrElse("")
      val torrentAPI = TorrentAPI(namespace)
      val torrentStatus = TorrentStatus(phase = phase, podName = podName.some)
      try
        val current = torrentAPI.get(crName).send(client).await
        if current.metadata.deletionTimestamp.isDefined then
          Logger[IO].debug(s"Torrent $crName being deleted, skipping status update").await
        else
          torrentAPI.replaceStatus(crName, current.copy(status = torrentStatus.some)).send(client).void.await
          Logger[IO].info(s"Status updated for $crName: $phase").await
      catch
        case ErrorResponse(error = ErrorStatus.NotFound) =>
          Logger[IO].warn(s"Torrent not found, skipping status update: $crName").await

  private def podNameFor(resource: Torrent): String =
    val prefix = resource.spec.infoHash.toLowerCase.take(10)
    s"torrentdam-torrent-$prefix"

  private def getPod(resource: Torrent): Pod =
    val downloadPath = resource.spec.downloadPath.getOrElse("")
    val name = resource.spec.name
    val baseContainer = Container(
      name = "torrentdam",
      image = "ghcr.io/torrentdam/cmd:latest".some,
      args = Seq(
        "torrent",
        "download",
        "--info-hash",
        resource.spec.infoHash,
        "--dht-node",
        resource.spec.dhtNode,
        "--events",
        "/var/torrentdam/events.json"
      ).some,
      workingDir = (Path("/data") / downloadPath / name).toString.some,
      env = Seq(
        EnvVar(
          name = "INFO_HASH",
          value = resource.spec.infoHash.some
        )
      ).some,
      volumeMounts = Seq(
        VolumeMount(
          name = "data",
          mountPath = "/data"
        ),
        VolumeMount(
          name = "events",
          mountPath = "/var/torrentdam"
        )
      ).some,
      resources = ResourceRequirements(
        requests = Map(
          "cpu" -> Quantity("500m"),
          "memory" -> Quantity("1Gi")
        )
      ).some
    )
    val container = baseContainer
    val eventsContainer = Container(
      name = "events",
      image = "alpine:3.21".some,
      command = Seq(
        "sh",
        "-c",
        // Wait for the events file to exist before starting the listener.
        // tail -F starts from the END when the file appears after tail starts,
        // which skips the TorrentMetadata line. Using tail -f (lowercase) after
        // the file exists ensures every connection reads from line 1.
        "while [ ! -f /var/torrentdam/events.json ]; do sleep 0.1; done; " +
        "exec nc -lk -p 9000 -e tail -n +1 -f /var/torrentdam/events.json"
      ).some,
      volumeMounts = Seq(
        VolumeMount(
          name = "events",
          mountPath = "/var/torrentdam"
        )
      ).some,
      ports = Seq(
        ContainerPort(
          containerPort = 9000,
          name = "events".some
        )
      ).some,
      restartPolicy = "Always".some
    )
    Pod(
      metadata = ObjectMeta(
        name = podNameFor(resource).some,
        namespace = resource.metadata.namespace,
        labels = Map(
          "app" -> "torrentdam",
          "torrent" -> resource.metadata.name.getOrElse("")
        ).some,
        ownerReferences = Seq(
          OwnerReference(
            apiVersion = "torrentdam.github.com/v1",
            kind = "Torrent",
            name = resource.metadata.name.getOrElse(""),
            uid = resource.metadata.uid.getOrElse(""),
            controller = true.some,
            blockOwnerDeletion = true.some
          )
        ).some
      ).some,
      spec = PodSpec(
        restartPolicy = "OnFailure".some,
        terminationGracePeriodSeconds = 300L.some,
        initContainers = Seq(eventsContainer).some,
        containers = Seq(container),
        volumes = Seq(
          Volume(
            name = "data",
            persistentVolumeClaim = PersistentVolumeClaimVolumeSource(
              claimName = resource.spec.pvcName
            ).some
          ),
          Volume(
            name = "events",
            emptyDir = EmptyDirVolumeSource().some
          )
        ).some
      ).some
    )

end Processor

final class ProcessorRegistry(supervisor: Supervisor[IO], client: KClient[IO], namespace: String)(using logger: Logger[IO]):

  private val processors: Ref[IO, Map[String, Processor]] =
    Ref.unsafe(Map.empty)

  def getForId(key: String): IO[Channel[IO, TorrentEvent]] =
    processors.get.flatMap { map =>
      map.get(key) match
        case Some(p) =>
          p.channel.isClosed.flatMap {
            case false => IO.pure(p.channel)
            case true  => spawnProcessor(key)
          }
        case None =>
          spawnProcessor(key)
    }

  def getDownloadState(key: String): IO[Option[DownloadState]] =
    processors.get.flatMap { map =>
      map.get(key) match
        case Some(p) => p.downloadState.get.map(_.some)
        case None    => IO.pure(None)
    }

  private def spawnProcessor(key: String): IO[Channel[IO, TorrentEvent]] =
    Channel.bounded[IO, TorrentEvent](1024).flatMap { ch =>
      val processor = Processor(ch, client, supervisor, key, namespace)
      supervisor.supervise(processor.run).as(processor)
    }.flatMap { p =>
      processors.update(_.updated(key, p)).as(p.channel)
    }

end ProcessorRegistry

object OperatorTorrentOps:
  def apply(client: KClient[IO], namespace: String, registry: ProcessorRegistry)(using logger: Logger[IO]): TorrentOps[IO] =
    new TorrentOps[IO]:
      def list: IO[List[TorrentInfo]] = async[IO]:
        val torrents = new TorrentAPI(namespace).list().send(client).await
        torrents.items.toList.map { t =>
          val key = t.metadata.name.getOrElse("")
          val ds = registry.getDownloadState(key).await
          TorrentInfo(
            name = t.spec.name,
            infoHash = t.spec.infoHash,
            phase = t.status.flatMap(_.phase).getOrElse("Unknown"),
            downloadPath = t.spec.downloadPath,
            labels = t.spec.labels,
            downloadState = ds
          )
        }

      def create(infoHash: String, name: String, downloadPath: Option[String], labels: List[String]): IO[Unit] = async[IO]:
        val pvcName = sys.env.getOrElse("PVC_NAME", "movies")
        val dhtNode = sys.env.getOrElse("DHT_NODE", "server.dht.svc.cluster.local:6881")
        val crName = infoHash.toLowerCase
        val torrent = Torrent(
          spec = TorrentSpec(
            infoHash = infoHash,
            pvcName = pvcName,
            dhtNode = dhtNode,
            name = name,
            downloadPath = downloadPath,
            labels = labels
          ),
          metadata = ObjectMeta(
            name = crName.some,
            namespace = namespace.some
          )
        )
        try
          new TorrentAPI(namespace).create(torrent).send(client).await
          Logger[IO].info(s"Torrent created via API: $crName").await
        catch
          case ErrorResponse(error = ErrorStatus.Conflict) =>
            Logger[IO].info(s"Torrent already exists: $crName").await
          case e =>
            Logger[IO].error(s"Failed to create torrent $crName: ${e.getMessage}").await
            throw e

      def delete(infoHash: String): IO[Unit] = async[IO]:
        val name = infoHash.toLowerCase
        try
          new TorrentAPI(namespace).delete(name).send(client).void.await
          Logger[IO].info(s"Torrent deleted via API: $name").await
        catch
          case ErrorResponse(error = ErrorStatus.NotFound) =>
            Logger[IO].warn(s"Torrent not found for deletion: $name").await
          case e =>
            Logger[IO].error(s"Failed to delete torrent $name: ${e.getMessage}").await
            throw e