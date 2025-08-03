package reports.adhoc

/**
 * Created by jimlu on 6/9/15.
 */
import com.twitter.util.Eval
import org.apache.spark.{SparkContext, SparkConf}

import org.json4s.jackson.JsonMethods._
import org.json4s.Xml.{toJson, toXml}

import scala.xml.{NodeSeq}

import reports.common._
import OpJsonProtocol._
import spray.json._

import com.datastax.spark.connector._

object Main extends Serializable {

  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55").setAppName("spark reports")
    .set("spark.executor.memory", "384m").set("spark.driver.memory", "384m")
  val sc = new SparkContext(conf) with Serializable
  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(2500)
  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(2500)

  val eval = new Eval with Serializable;
  def main(args:Array[String]) = {
    val xml = eval[NodeSeq](args(0))

    val queries =
      if ((xml \\ "queries" size) == 1) {
        val json = compact(toJson(xml \\ "batch") \\ "queries")
        List(json.parseJson.convertTo[Composite])
      }
      else {
        val json = compact(toJson(xml))
        json.parseJson.convertTo[BatchedQuery].batch.queries
      }
    TreeParser.processQueries(queries, args(1))
  }
}
