import cats.data.Kleisli
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import com.comcast.ip4s.{host, Port}
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import org.http4s.*
import org.http4s.circe.*
import org.http4s.dsl.io.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.{Server, ServerBuilder}
import org.legogroup.woof.{given, *}
import org.typelevel.ci.*

import java.util.UUID

case class TorrentInfo(
  name: String,
  infoHash: String,
  phase: String,
  downloadPath: Option[String],
  labels: List[String],
  downloadState: Option[DownloadState] = None
)

trait TorrentOps[F[_]]:
  def list: F[List[TorrentInfo]]
  def create(infoHash: String, name: String, downloadPath: Option[String], labels: List[String]): F[Unit]
  def delete(infoHash: String): F[Unit]

case class MagnetInfo(infoHash: String, displayName: Option[String])

object TransmissionServer:

  def stream(ops: TorrentOps[IO], port: Int)(using logger: Logger[IO]): Stream[IO, Nothing] =
    Stream.resource(server(ops, port)).flatMap(_ => Stream.never[IO])

  def server(ops: TorrentOps[IO], port: Int)(using logger: Logger[IO]): Resource[IO, org.http4s.server.Server] =
    val app = routes(ops)
    EmberServerBuilder
      .default[IO]
      .withHost(host"0.0.0.0")
      .withPort(Port.fromInt(port).getOrElse(sys.error("invalid port")))
      .withHttpApp(app)
      .build

  private val SessionHeader = ci"X-Transmission-Session-Id"

  def routes(ops: TorrentOps[IO])(using logger: Logger[IO]): HttpApp[IO] =
    import org.http4s.dsl.io.{*, given}

    Kleisli:
      case req @ POST -> Root / "transmission" / "rpc" =>
        val sessionId = req.headers.get(SessionHeader).map(_.head.value)
        for
          _ <- Logger[IO].debug(s"POST /transmission/rpc session-id=$sessionId")
          resp <- sessionId match
            case None =>
              val sid = UUID.randomUUID().toString
              Logger[IO].debug(s"No session-id, returning 409 with $sid") *>
              Conflict(
                Json.obj("result" -> Json.fromString("needs-session-id")),
                Headers(Header.Raw(SessionHeader, sid))
              )
            case Some(_) =>
              for
                body <- req.as[Json]
                _ <- Logger[IO].debug(s"RPC Body: ${body.noSpaces}")
                result <- handleRpc(ops, body).handleErrorWith { e =>
                  Logger[IO].error(s"RPC handler error: ${e.getMessage}") *>
                    IO.pure(Json.obj("result" -> Json.fromString(s"internal error: ${e.getMessage}")))
                }
                _ <- Logger[IO].debug(s"RPC Result: ${result.noSpaces}")
                response <- Ok(result)
              yield response
        yield resp
      case req @ GET -> Root =>
        Ok("TorrentDam Transmission RPC")
      case req @ GET -> Root / "transmission" / "rpc" =>
        val sid = UUID.randomUUID().toString
        Logger[IO].debug(s"GET /transmission/rpc, returning 409 with $sid") *>
        Conflict(
          Json.obj("result" -> Json.fromString("needs-session-id")),
          Headers(Header.Raw(SessionHeader, sid))
        )
      case req @ _ =>
        Logger[IO].warn(s"Unmatched: ${req.method} ${req.uri}") *>
        NotFound()

  def handleRpc(ops: TorrentOps[IO], body: Json)(using logger: Logger[IO]): IO[Json] =
    val method = body.hcursor.get[String]("method").getOrElse("")
    val arguments = body.hcursor.get[Json]("arguments").getOrElse(Json.obj())
    method match
      case "session-get"      => IO.pure(sessionGet)
      case "torrent-get"      => torrentGet(ops, arguments)
      case "torrent-add"      => torrentAdd(ops, arguments)
      case "torrent-remove"   => torrentRemove(ops, arguments)
      case "torrent-set" | "torrent-start" | "torrent-stop" | "torrent-verify" |
           "torrent-reannounce" | "queue-move-top" | "queue-move-up" | "queue-move-down" |
           "queue-move-bottom" | "session-set" | "blocklist-update" | "port-test" |
           "torrent-rename-path" | "session-stats" | "free-space" =>
        IO.pure(success)
      case _                  =>
        Logger[IO].warn(s"Unsupported RPC method: '$method'").as(
          Json.obj("result" -> Json.fromString(s"method '$method' not supported"))
        )

  private val success: Json =
    Json.obj("result" -> Json.fromString("success"), "arguments" -> Json.obj())

  private val sessionGet: Json =
    Json.obj(
      "result" -> Json.fromString("success"),
      "arguments" -> Json.obj(
        "rpc-version" -> Json.fromInt(15),
        "rpc-version-minimum" -> Json.fromInt(1),
        "version" -> Json.fromString("4.0.0 (TorrentDam)"),
        "download-dir" -> Json.fromString("/"),
        "download-dir-free-space" -> Json.fromLong(0),
        "seedRatioLimit" -> Json.fromDoubleOrNull(0.0),
        "seedRatioLimited" -> Json.fromBoolean(true),
        "idle-seeding-limit" -> Json.fromInt(30),
        "idle-seeding-limit-enabled" -> Json.fromBoolean(false),
        "alt-speed-enabled" -> Json.fromBoolean(false),
        "alt-speed-down" -> Json.fromInt(0),
        "alt-speed-up" -> Json.fromInt(0),
        "alt-speed-time-begin" -> Json.fromInt(540),
        "alt-speed-time-end" -> Json.fromInt(1020),
        "alt-speed-time-day" -> Json.fromInt(127),
        "alt-speed-time-enabled" -> Json.fromBoolean(false),
        "peer-port" -> Json.fromInt(51413),
        "peer-port-random-on-start" -> Json.fromBoolean(false),
        "port-forwarding-enabled" -> Json.fromBoolean(false),
        "dht-enabled" -> Json.fromBoolean(true),
        "lpd-enabled" -> Json.fromBoolean(false),
        "pex-enabled" -> Json.fromBoolean(true),
        "utp-enabled" -> Json.fromBoolean(true),
        "encryption" -> Json.fromString("preferred"),
        "peer-limit-global" -> Json.fromInt(200),
        "peer-limit-per-torrent" -> Json.fromInt(50),
        "speed-limit-down" -> Json.fromInt(0),
        "speed-limit-down-enabled" -> Json.fromBoolean(false),
        "speed-limit-up" -> Json.fromInt(0),
        "speed-limit-up-enabled" -> Json.fromBoolean(false),
        "download-queue-size" -> Json.fromInt(999),
        "download-queue-enabled" -> Json.fromBoolean(false),
        "seed-queue-size" -> Json.fromInt(999),
        "seed-queue-enabled" -> Json.fromBoolean(false),
        "queue-stalled-enabled" -> Json.fromBoolean(false),
        "queue-stalled-minutes" -> Json.fromInt(30),
        "start-added-torrents" -> Json.fromBoolean(true),
        "rename-partial-files" -> Json.fromBoolean(false),
        "trash-original-torrent-files" -> Json.fromBoolean(false),
        "incomplete-dir" -> Json.fromString("/"),
        "incomplete-dir-enabled" -> Json.fromBoolean(false),
        "blocklist-enabled" -> Json.fromBoolean(false),
        "blocklist-url" -> Json.fromString(""),
        "blocklist-size" -> Json.fromInt(0),
        "cache-size-mb" -> Json.fromInt(4),
        "units" -> Json.obj(
          "speed-units" -> Json.arr(
            Json.fromString("KiB/s"), Json.fromString("MiB/s"),
            Json.fromString("GiB/s"), Json.fromString("TiB/s")
          ),
          "speed-bytes" -> Json.fromInt(1024),
          "size-units" -> Json.arr(
            Json.fromString("KiB"), Json.fromString("MiB"),
            Json.fromString("GiB"), Json.fromString("TiB")
          ),
          "size-bytes" -> Json.fromInt(1024),
          "memory-units" -> Json.arr(
            Json.fromString("KiB"), Json.fromString("MiB"),
            Json.fromString("GiB"), Json.fromString("TiB")
          ),
          "memory-bytes" -> Json.fromInt(1024)
        )
      )
    )

  private def torrentGet(ops: TorrentOps[IO], arguments: Json): IO[Json] =
    ops.list.map { torrents =>
      val idsFilter = arguments.hcursor.get[Json]("ids").toOption
      val filtered = idsFilter match
        case Some(idsJson) =>
          idsJson.asArray match
            case Some(arr) =>
              val ids = arr.toList.flatMap { j =>
                j.asString.orElse(j.asNumber.map(_.toString))
              }
              if ids.exists(id => id == "all" || id == "recently-active") then torrents
              else torrents.filter { t =>
                ids.contains(t.infoHash) || ids.contains(t.infoHash.hashCode.toString)
              }
            case None => torrents
        case None => torrents
      val mapped = filtered.map(t => torrentToJson(t))
      Json.obj(
        "result" -> Json.fromString("success"),
        "arguments" -> Json.obj(
          "torrents" -> Json.fromValues(mapped)
        )
      )
    }

  private def torrentToJson(t: TorrentInfo): Json =
    val ds = t.downloadState
    val isFinished = t.phase == "Succeeded" || ds.exists(_.isFinished)
    val isFailed = t.phase == "Failed"
    val downloadDir = t.downloadPath.filter(_.nonEmpty).getOrElse("/")
    val downloadDirAbs = if (downloadDir.startsWith("/")) downloadDir else "/" + downloadDir
    val totalSize = ds.map(_.totalSize).getOrElse(1L)
    val leftUntilDone = ds.map(_.leftUntilDone).getOrElse(if isFinished then 0L else 1L)
    val downloadedEver = ds.map(_.downloadedBytes).getOrElse(0L)
    val fileCount = ds.map(_ => 1).getOrElse(0)
    val percentDone =
      if isFinished then 1.0
      else if totalSize > 0 then (totalSize - leftUntilDone).toDouble / totalSize.toDouble
      else 0.0
    val pieceCount = ds.map(_.totalPieces).getOrElse(0L)
    val pieceSize = ds.map(_.pieceLength).getOrElse(0L)
    val all: Map[String, Json] = Map(
      "id" -> Json.fromInt(t.infoHash.hashCode),
      "hashString" -> Json.fromString(t.infoHash),
      "name" -> Json.fromString(t.name),
      "downloadDir" -> Json.fromString(downloadDirAbs),
      "totalSize" -> Json.fromLong(totalSize),
      "sizeWhenDone" -> Json.fromLong(totalSize),
      "leftUntilDone" -> Json.fromLong(leftUntilDone),
      "desiredAvailable" -> Json.fromLong(leftUntilDone),
      "percentDone" -> Json.fromDoubleOrNull(percentDone),
      "metadataPercentComplete" -> Json.fromDoubleOrNull(1.0),
      "isFinished" -> Json.fromBoolean(isFinished),
      "isStalled" -> Json.fromBoolean(false),
      "eta" -> Json.fromLong(-1),
      "etaIdle" -> Json.fromLong(-1),
      "status" -> Json.fromInt(phaseToStatus(t.phase)),
      "error" -> Json.fromInt(if isFailed then 3 else 0),
      "errorString" -> Json.fromString(if isFailed then "Download failed" else ""),
      "secondsDownloading" -> Json.fromLong(0),
      "secondsSeeding" -> Json.fromLong(0),
      "activityDate" -> Json.fromLong(0),
      "addedDate" -> Json.fromLong(0),
      "doneDate" -> Json.fromLong(0),
      "startDate" -> Json.fromLong(0),
      "rateDownload" -> Json.fromLong(ds.map(_.downloadRate(System.currentTimeMillis())).getOrElse(0L)),
      "rateUpload" -> Json.fromLong(0),
      "uploadedEver" -> Json.fromLong(0),
      "downloadedEver" -> Json.fromLong(downloadedEver),
      "haveValid" -> Json.fromLong(downloadedEver),
      "haveUnchecked" -> Json.fromLong(0),
      "corruptEver" -> Json.fromLong(0),
      "uploadRatio" -> Json.fromDoubleOrNull(0.0),
      "peersConnected" -> Json.fromInt(0),
      "peersGettingFromUs" -> Json.fromInt(0),
      "peersSendingToUs" -> Json.fromInt(0),
      "peersFrom" -> Json.obj(
        "fromCache" -> Json.fromInt(0),
        "fromDht" -> Json.fromInt(0),
        "fromIncoming" -> Json.fromInt(0),
        "fromLpd" -> Json.fromInt(0),
        "fromLtep" -> Json.fromInt(0),
        "fromPex" -> Json.fromInt(0),
        "fromTracker" -> Json.fromInt(0)
      ),
      "seedRatioLimit" -> Json.fromDoubleOrNull(0.0),
      "seedRatioMode" -> Json.fromInt(0),
      "seedIdleLimit" -> Json.fromLong(0),
      "seedIdleMode" -> Json.fromInt(0),
      "fileCount" -> Json.fromInt(fileCount),
      "file-count" -> Json.fromInt(fileCount),
      "pieceCount" -> Json.fromLong(pieceCount),
      "pieceSize" -> Json.fromLong(pieceSize),
      "pieces" -> Json.fromString(""),
      "queuePosition" -> Json.fromInt(0),
      "bandwidthPriority" -> Json.fromInt(0),
      "honorsSessionLimits" -> Json.fromBoolean(true),
      "downloadLimit" -> Json.fromInt(0),
      "downloadLimited" -> Json.fromBoolean(false),
      "uploadLimit" -> Json.fromInt(0),
      "uploadLimited" -> Json.fromBoolean(false),
      "maxConnectedPeers" -> Json.fromInt(50),
      "peer-limit" -> Json.fromInt(50),
      "comment" -> Json.fromString(""),
      "creator" -> Json.fromString(""),
      "dateCreated" -> Json.fromLong(0),
      "isPrivate" -> Json.fromBoolean(false),
      "primary-mime-type" -> Json.fromString("application/octet-stream"),
      "sequentialDownload" -> Json.fromBoolean(false),
      "sequentialDownloadFromPiece" -> Json.fromInt(0),
      "labels" -> Json.fromValues(t.labels.map(Json.fromString)),
      "group" -> Json.fromString(""),
      "trackers" -> Json.arr(),
      "trackerStats" -> Json.arr(),
      "files" -> Json.arr(),
      "fileStats" -> Json.arr(),
      "priorities" -> Json.arr(),
      "wanted" -> Json.arr()
    )
    Json.fromFields(all.toSeq)

  private def phaseToStatus(phase: String): Int =
    phase match
      case "Pending"   => 3
      case "Running"   => 4
      case "Succeeded" => 6
      case "Failed"    => 0
      case _           => 0

  private def torrentAdd(ops: TorrentOps[IO], arguments: Json)(using logger: Logger[IO]): IO[Json] =
    val filename = arguments.hcursor.get[String]("filename").getOrElse("")
    parseMagnet(filename) match
      case Some(m) =>
        val name = m.displayName.getOrElse(m.infoHash.toLowerCase)
        val segment = Option(java.nio.file.Path.of(name).getFileName)
          .map(_.toString.trim)
          .filter(_.nonEmpty)
          .getOrElse(m.infoHash.toLowerCase)
          .replace(":", "_")
        val clientDir = arguments.hcursor.get[String]("download-dir").toOption
          .filter(_.nonEmpty)
        val labels = arguments.hcursor.get[List[String]]("labels").getOrElse(Nil)
        ops.list.flatMap { existing =>
          val isDuplicate = existing.exists(_.infoHash.equalsIgnoreCase(m.infoHash))
          if isDuplicate then
            Logger[IO].info(s"Torrent already exists: ${m.infoHash}").as(
              Json.obj(
                "result" -> Json.fromString("success"),
                "arguments" -> Json.obj(
                  "torrent-duplicate" -> Json.obj(
                    "id" -> Json.fromInt(m.infoHash.hashCode),
                    "hashString" -> Json.fromString(m.infoHash),
                    "name" -> Json.fromString(name)
                  )
                )
              )
            )
          else
            ops.create(m.infoHash, segment, clientDir, labels).as(
              Json.obj(
                "result" -> Json.fromString("success"),
                "arguments" -> Json.obj(
                  "torrent-added" -> Json.obj(
                    "id" -> Json.fromInt(m.infoHash.hashCode),
                    "hashString" -> Json.fromString(m.infoHash),
                    "name" -> Json.fromString(name)
                  )
                )
              )
            )
        }
      case None =>
        Logger[IO].warn(s"Could not parse magnet URI: $filename").as(
          Json.obj("result" -> Json.fromString("could not parse magnet URI"))
        )

  private def torrentRemove(ops: TorrentOps[IO], arguments: Json)(using logger: Logger[IO]): IO[Json] =
    val idsJson = arguments.hcursor.get[Json]("ids").getOrElse(Json.arr())
    idsJson.asArray match
      case Some(arr) =>
        val rawIds = arr.toList.flatMap { j =>
          j.asString.orElse(j.asNumber.map(_.toString))
        }
        if rawIds.exists(id => id == "all" || id == "recently-active") then
          ops.list.flatMap { torrents =>
            torrents.traverse(t => ops.delete(t.infoHash))
          }.as(success)
        else
          ops.list.flatMap { torrents =>
            val toDelete = torrents.filter { t =>
              rawIds.contains(t.infoHash) ||
              rawIds.contains(t.infoHash.hashCode.toString) ||
              rawIds.contains(t.infoHash.toLowerCase)
            }
            if toDelete.isEmpty then
              Logger[IO].warn(s"torrent-remove: no matching torrents for ids=$rawIds").as(success)
            else
              toDelete.traverse(t => ops.delete(t.infoHash)).as(success)
          }
      case None =>
        Logger[IO].warn("torrent-remove: ids is not an array").as(success)

  private def parseMagnet(magnet: String): Option[MagnetInfo] =
    Uri.fromString(magnet).toOption.flatMap { uri =>
      val infoHash = uri.query.params.get("xt")
        .collect { case s"urn:btih:$hash" if hash.length == 40 => hash.toUpperCase }
      val displayName = uri.query.params.get("dn")
      infoHash.map(hash => MagnetInfo(hash, displayName))
    }