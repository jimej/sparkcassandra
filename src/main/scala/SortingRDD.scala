/**
 * Created by jimlu on 5/6/15.
 */
import com.datastax.spark.connector._
import org.apache.spark.{SparkContext, SparkConf}
import java.io._
import scala.util.parsing.json._
import org.apache.spark.SparkContext._
import java.net.URL

object SortingRDD extends App {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "127.0.0.1")
  val sc = new SparkContext("local", "test", conf)

  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(250000).where("audit_run_id=?", 83463).map(x=>(x.getString("id"), x.getString("url"), x.getInt("status")))
                .sortBy(x=>(new URL(x._2).getHost, x._3)).cache()
  pages.collect foreach println

}
