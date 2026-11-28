package eu.webrobot.plugins.enrichment

import eu.webrobot.plugin.sdk.{WArgs, WRow, WSourceStage, WebroStageContext}

import java.io.{BufferedReader, ByteArrayOutputStream, InputStream, InputStreamReader}
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.{Duration, ZoneOffset, ZonedDateTime}
import java.time.format.DateTimeFormatter
import java.util.zip.{GZIPInputStream, GZIPOutputStream}
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import scala.util.Try

/**
 * bulkImport — copies a LARGE line-based open-data file (gzipped or not: TSV, CSV, JSONL…) from an HTTP(S) URL into
 * the object store as gzipped parts of `chunkLines` lines, streaming: the file is never held in memory and never
 * becomes pipeline rows. The pipeline gets ONE ROW PER PART (path, lines, bytes), so a file of billions of lines
 * (e.g. the Common Crawl web graph) does not hit the engine's source cache; the parts are then read in parallel —
 * by Spark (load_csv on the prefix) or as an external table (Trino).
 *
 * Pipeline YAML:
 * {{{
 * - stage: bulkImport
 *   args:
 *     - url: "https://data.commoncrawl.org/projects/hyperlinkgraph/cc-main-2026-sep-oct-nov/domain/cc-main-2026-sep-oct-nov-domain-vertices.txt.gz"
 *       out: "s3a://sparklogs-data/job-outputs/org-<org>/ccgraph/cc-main-2026-sep-oct-nov/domain-vertices/"   # bucket + prefix the job's keys may write (the tenant's prefix)
 *       chunkLines: 5000000      # lines per part (default 5,000,000)
 *       ext: "tsv.gz"            # part file extension (default tsv.gz)
 *       skipPrefix: "#"          # optional: drop lines starting with this (comments)
 *       keepHeader: false        # optional: the first line is a header, repeated at the top of every part
 *       maxLines: 0              # optional: stop after N lines (tests); 0 = all
 * }}}
 * Object store: endpoint and keys of the job's own s3a configuration (spark.hadoop.fs.s3a.*), or `endpoint` in the
 * spec; requests are signed with AWS SigV4 (path style), no extra dependency. The keys are the tenant's: `out` must be
 * under a prefix they may write (job-outputs/org-<org>/…), otherwise MinIO answers 403. The part objects are overwritten.
 */
class BulkImportStage extends WSourceStage {

  override def name: String = "bulkImport"

  override def produce(args: WArgs, ctx: WebroStageContext): Iterator[WRow] = {
    val spec = HttpSourceStage.asMap(args.opt(0).orNull)
    val urls = HttpSourceStage.urlsOf(spec)
    val out  = spec.get("out").map(_.toString.trim).filter(_.nonEmpty)
      .getOrElse(throw new IllegalArgumentException("bulkImport: `out` (s3a://bucket/prefix/) is required"))
    val store = BulkImportStage.storeOf(spec, ctx)
    urls.iterator.zipWithIndex.flatMap { case (u, i) =>
      BulkImportStage.importOne(u, if (urls.size > 1) f"f$i%02d-" else "", out, spec, store, ctx)
    }
  }
}

object BulkImportStage {

  final case class Store(endpoint: String, access: String, secret: String, region: String)

  private def str(spec: Map[String, Any], k: String, d: String): String = spec.get(k).map(String.valueOf).map(_.trim).filter(_.nonEmpty).getOrElse(d)
  private def long(spec: Map[String, Any], k: String, d: Long): Long = spec.get(k).flatMap(v => Try(v.toString.trim.toDouble.toLong).toOption).getOrElse(d)
  private def bool(spec: Map[String, Any], k: String): Boolean = spec.get(k).exists(v => Set("true", "1", "yes").contains(String.valueOf(v).trim.toLowerCase))

  def storeOf(spec: Map[String, Any], ctx: WebroStageContext): Store = {
    def conf(keys: String*): String = keys.iterator.map(k => ctx.config(k, "")).find(_.nonEmpty).getOrElse("")
    var ep = str(spec, "endpoint", conf("spark.hadoop.fs.s3a.endpoint", "webrobot.minio.endpoint"))
    if (ep.isEmpty) ep = sys.env.getOrElse("MINIO_ENDPOINT", "")
    if (ep.isEmpty) throw new IllegalStateException("bulkImport: no object-store endpoint (spark.hadoop.fs.s3a.endpoint)")
    if (!ep.startsWith("http")) ep = "https://" + ep
    Store(ep.stripSuffix("/"),
      conf("spark.hadoop.fs.s3a.access.key", "webrobot.minio.access-key"),
      conf("spark.hadoop.fs.s3a.secret.key", "webrobot.minio.secret-key"),
      str(spec, "region", "us-east-1"))
  }

  private lazy val http: HttpClient =
    HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30)).followRedirects(HttpClient.Redirect.NORMAL).build()

  /** Opens the source; a busy server (429/5xx, e.g. Common Crawl "SlowDown") is retried with a growing pause. */
  private def open(url: String, timeoutMs: Long, attempts: Int = 6): InputStream = {
    val req = HttpRequest.newBuilder(URI.create(url)).GET().timeout(Duration.ofMillis(timeoutMs))
      .header("User-Agent", "WebRobotBot/1.0 (+https://www.webrobot.eu/bot)").build()
    val resp = http.send(req, HttpResponse.BodyHandlers.ofInputStream())
    val code = resp.statusCode()
    if (code / 100 == 2) resp.body()
    else {
      Try(resp.body().close())
      if ((code == 429 || code >= 500) && attempts > 1) { Thread.sleep(20000L * (7 - attempts)); open(url, timeoutMs, attempts - 1) }
      else throw new RuntimeException(s"bulkImport $code: $url")
    }
  }

  /** Streams one URL into parts; each part is uploaded when full and yields its row. */
  def importOne(url: String, tag: String, out: String, spec: Map[String, Any], store: Store, ctx: WebroStageContext): Iterator[WRow] = {
    val (bucket, prefix0) = splitS3(out)
    val prefix     = if (prefix0.isEmpty || prefix0.endsWith("/")) prefix0 else prefix0 + "/"
    val chunk      = math.max(1000L, long(spec, "chunkLines", 5000000L))
    val ext        = str(spec, "ext", "tsv.gz")
    val skip       = str(spec, "skipPrefix", "")
    val keepHeader = bool(spec, "keepHeader")
    val maxLines   = long(spec, "maxLines", 0L)
    val gunzip     = spec.get("gzip").map(v => Set("true", "1", "yes").contains(String.valueOf(v).trim.toLowerCase))
      .getOrElse(url.toLowerCase.takeWhile(_ != '?').endsWith(".gz"))
    val raw    = open(url, long(spec, "timeout", 7200000L))
    val in     = if (gunzip) new GZIPInputStream(raw, 1 << 16) else raw
    val reader = new BufferedReader(new InputStreamReader(in, UTF_8), 1 << 20)
    val header = if (keepHeader) Option(reader.readLine()) else None
    var total  = 0L
    var part   = 0
    var done   = false

    new Iterator[WRow] {
      private var nextRow: Option[WRow] = None
      private def fill(): Unit = if (nextRow.isEmpty && !done) {
        val buf = new ByteArrayOutputStream(8 << 20)
        val gz  = new GZIPOutputStream(buf, 1 << 16)
        header.foreach { h => gz.write(h.getBytes(UTF_8)); gz.write('\n') }
        var n = 0L
        var line = reader.readLine()
        while (line != null && n < chunk && (maxLines <= 0 || total < maxLines)) {
          if (skip.isEmpty || !line.startsWith(skip)) { gz.write(line.getBytes(UTF_8)); gz.write('\n'); n += 1; total += 1 }
          if (n < chunk && (maxLines <= 0 || total < maxLines)) line = reader.readLine()
        }
        gz.close()
        if (line == null || (maxLines > 0 && total >= maxLines)) { done = true; Try(reader.close()) }
        if (n > 0) {
          val key  = f"$prefix$tag$part%05d.$ext"
          val data = buf.toByteArray
          put(store, bucket, key, data)
          ctx.log(s"[bulkImport] part $part: $n lines, ${data.length} bytes → s3a://$bucket/$key (total $total)")
          nextRow = Some(WRow.empty.set("part", part.toString).set("path", s"s3a://$bucket/$key")
            .set("lines", n.toString).set("bytes", data.length.toString).set("source_url", url))
          part += 1
        }
      }
      def hasNext: Boolean = { fill(); nextRow.nonEmpty }
      def next(): WRow = { fill(); val r = nextRow.get; nextRow = None; r }
    }
  }

  def splitS3(uri: String): (String, String) = {
    val s = uri.replaceFirst("^s3a?://", "")
    val i = s.indexOf('/')
    if (i < 0) (s, "") else (s.substring(0, i), s.substring(i + 1))
  }

  // ── S3 PUT signed with AWS Signature V4 (path style) ─────────────────────────────────────────────

  private def hex(b: Array[Byte]): String = b.map(x => f"${x & 0xff}%02x").mkString
  private def sha256(b: Array[Byte]): Array[Byte] = MessageDigest.getInstance("SHA-256").digest(b)
  private def hmac(key: Array[Byte], msg: String): Array[Byte] = {
    val m = Mac.getInstance("HmacSHA256"); m.init(new SecretKeySpec(key, "HmacSHA256")); m.doFinal(msg.getBytes(UTF_8))
  }
  private def uriEncode(path: String): String =
    path.split("/", -1).map(seg => java.net.URLEncoder.encode(seg, "UTF-8").replace("+", "%20").replace("*", "%2A").replace("%7E", "~")).mkString("/")

  def put(store: Store, bucket: String, key: String, data: Array[Byte], attempts: Int = 4): Unit = {
    val uri       = URI.create(s"${store.endpoint}/$bucket/${uriEncode(key)}")
    val defPort   = if (uri.getScheme == "https") 443 else 80
    val host      = if (uri.getPort == -1 || uri.getPort == defPort) uri.getHost else s"${uri.getHost}:${uri.getPort}"
    val now       = ZonedDateTime.now(ZoneOffset.UTC)
    val amzDate   = now.format(DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'"))
    val dateStamp = now.format(DateTimeFormatter.ofPattern("yyyyMMdd"))
    val payload   = hex(sha256(data))
    val signed    = "host;x-amz-content-sha256;x-amz-date"
    val canonical = s"PUT\n${uri.getRawPath}\n\nhost:$host\nx-amz-content-sha256:$payload\nx-amz-date:$amzDate\n\n$signed\n$payload"
    val scope     = s"$dateStamp/${store.region}/s3/aws4_request"
    val toSign    = s"AWS4-HMAC-SHA256\n$amzDate\n$scope\n${hex(sha256(canonical.getBytes(UTF_8)))}"
    val kSigning  = hmac(hmac(hmac(hmac(("AWS4" + store.secret).getBytes(UTF_8), dateStamp), store.region), "s3"), "aws4_request")
    val auth      = s"AWS4-HMAC-SHA256 Credential=${store.access}/$scope, SignedHeaders=$signed, Signature=${hex(hmac(kSigning, toSign))}"
    val req = HttpRequest.newBuilder(uri).timeout(Duration.ofMinutes(10))
      .header("x-amz-date", amzDate).header("x-amz-content-sha256", payload).header("Authorization", auth)
      .header("Content-Type", "application/gzip")
      .PUT(HttpRequest.BodyPublishers.ofByteArray(data)).build()
    val res = Try(http.send(req, HttpResponse.BodyHandlers.ofString()))
    val ok  = res.toOption.exists(_.statusCode() / 100 == 2)
    if (!ok) {
      val why = res.fold(e => e.toString, r => s"HTTP ${r.statusCode()} ${r.body().take(300)}")
      if (attempts > 1) { Thread.sleep(2000L * (5 - attempts)); put(store, bucket, key, data, attempts - 1) }
      else throw new RuntimeException(s"bulkImport: upload failed for s3a://$bucket/$key: $why")
    }
  }
}
