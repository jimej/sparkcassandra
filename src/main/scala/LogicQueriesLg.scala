import org.apache.spark.{SparkContext, SparkConf}
import com.datastax.spark.connector._
import org.apache.spark._
import java.io._
import scala.util.parsing.json._
import org.apache.spark.SparkContext._

object LogicQueriesLg extends App {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55")
  val sc = new SparkContext("local", "test", conf)

  val start = System.nanoTime()
  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(250000).where("audit_run_id=?", 83463).cache()
//  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(250000).where("audit_run_id=?", 83736).map(x=>(x.getString("id"), x)).cache()

  //find all accounts

  val accounts = tags.groupBy(x=>x.getString("account")).keys.collect()

  val writer = new PrintWriter(new File("output_83463_remote_spark.txt"))
  val nano = 1000000
  accounts foreach { account =>
    val t0 = System.nanoTime()
    writer.println("************ account: " + account)
    val tags_filtered = tags.filter(z=>z.getString("account") == account)
    val grouped = tags_filtered.map(x => (x.getString("page_id"), JSON.parseFull(x.getString("variables")).get.asInstanceOf[Map[String, String]]))
      .flatMap(x => x._2.toList.map(y => (y._1, (Set(y._2), Set(x._1)))))
      .reduceByKey((x, y) => (x._1 ++ y._1, x._2 ++ y._2)).collect()
    grouped foreach (x => writer.println("var: " + x._1 + "\t #values: " + x._2._1.size + "\t #pages: " + x._2._2.size))
    val duration = (System.nanoTime()-t0)/nano
    writer.println("############ account: " + account + "\t" + "duration: " + duration + "ms")
  }
  writer.close()
  val end = System.nanoTime()
  println("total time: " + (end-start)/nano) //local: 330959  //remote: 353788
}
