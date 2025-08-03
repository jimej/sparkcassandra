import org.apache.spark.{SparkContext, SparkConf}
import com.datastax.spark.connector._
//import org.apache.spark._
import java.io._
import scala.util.parsing.json._
import org.apache.spark.SparkContext._
/**
 * Created by jimlu on 5/20/15.
 */
object FullTableQueries extends App {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55").setAppName("full table").setMaster("local")
  val sc = new SparkContext(conf)

  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(500000).where("audit_run_id=?", 83736)
  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(500000).where("audit_run_id=?", 83736)

  println(tags.keyBy(x=>x.getString("page_id")).map(x=>Set(x._2.getString("tag_id"))).reduce((x,y) => x ++ y))

}
