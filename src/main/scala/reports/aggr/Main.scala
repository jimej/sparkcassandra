package reports.aggr

/**
 * Created by jimlu on 6/9/15.
 */
import com.twitter.util.Eval
import org.apache.spark.{SparkContext, SparkConf}

import org.json4s.jackson.JsonMethods._
import org.json4s.Xml.{toJson, toXml}

import scala.xml.{NodeSeq}
import reports.common._
import PreComputedProtocol._
import spray.json._
import com.datastax.spark.connector._

object Main {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55").setAppName("spark reports")
  val sc = new SparkContext(conf)
  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(25000).cache
  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(25000).cache
  val eval = new Eval with Serializable
  def main(args:Array[String]) = {
    val xml = eval[NodeSeq](args(0))

    xml \\ "queries" foreach { node =>
      val json = compact(toJson(node) \\ "queries").parseJson
      (node\("queryType") head).text match {
        case "full_vendor" => FullVendorReport.processQuery(json.convertTo[FullVendor], args(1))
        case "summary_stats" => StatsReport.processQuery(json.convertTo[SummaryStats], args(1))
        case _ => // non-action email
      }
    }

  }

}
