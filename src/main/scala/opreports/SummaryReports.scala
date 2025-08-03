package opreports

import com.twitter.util.Eval
import org.apache.spark.{SparkContext, SparkConf}

import org.json4s.jackson.JsonMethods._
import org.json4s.Xml.{toJson, toXml}

import scala.xml.{NodeSeq}
import opreports._
import PreComputedProtocol._
import spray.json._
import com.datastax.spark.connector._
/**
 * Created by jimlu on 6/3/15.
 */
object SummaryReports {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55").setAppName("spark reports")
  val sc = new SparkContext(conf) //with Serializable
  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(25000).cache
  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(25000).cache
  val eval = new Eval with Serializable
  def main(args:Array[String]) = {
    val acct1 = "UA-12825753-21"
    val acct2 = "ag-adi-de-prod"
    //get xml, use its subsection to determine its type; the other subsection to convert to Object
    //then call either FullVendorReport.processQuery or SummaryStatsReport.processQUery
    val xml = eval[NodeSeq](args(0))

    xml \\ "queries" foreach { node =>
      val json = compact(toJson(node) \\ "queries").parseJson
      (node\("queryType") head).text match {
        case "full_vendor" => FullVendorReport.processQuery(json.convertTo[FullVendor], args(1))
        case "summary_stats" => StatsReport.processQuery(json.convertTo[SummaryStats], args(1))
        case _ => // non-action email
      }
    }

    //    val start = System.nanoTime()
    //    FullVendorReport.processQuery(List(83463, 83736), acct1, acct2) foreach println
    //    val end = System.nanoTime()
    //    println((end-start)/1000000000 + "seconds")


    //    SummaryStatsReport.processQuery("83463").collect foreach println

  }

}

