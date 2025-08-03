

/**
 * Created by jimlu on 5/5/15.
 */
import com.datastax.spark.connector._
import org.apache.spark.{SparkContext, SparkConf}
import java.io._
import scala.util.parsing.json._
import org.apache.spark.SparkContext._

object LogicQuery_Domain extends App {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55")
  val sc = new SparkContext("local", "test", conf)

  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(250000).where("audit_run_id=?", 83736)

  //find all pages: with page status=404; has adobe analytics with c9='error'
  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(250000).where("audit_run_id=?", 83736).filter(_.getInt("status")==200).map(x=>(x.getString("id"), x.getString("url"))).cache()

  val result = tags.filter(_.getInt("tag_id") == 119)
      .map(row => (row.getString("page_id"), JSON.parseFull(row.getString("variables")).get.asInstanceOf[Map[String,String]]))
      .filter(!_._2.get("cd14").isEmpty) //c9 is set or c9 set to "Error"
      .join(pages)
      .map(x=>(x._2._2, x._2._1))
      .keys

  result.collect foreach println
//      .map(x=>((x._1, x._2._2), x._2._1))
//      .flatMap(x=>x._2.toList.map(y=>(y._1,(Set(y._2), Set(x._1)))))
//      .reduceByKey((x,y)=>(x._1 ++ y._1, x._2 ++ y._2))
//      .filter(x=>x._2._1.size ==1).map(x=>x._2._2)  `

}
