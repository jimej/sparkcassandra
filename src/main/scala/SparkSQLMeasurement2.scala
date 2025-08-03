/**
 * Created by jimlu on 5/6/15.
 */

import java.io.{File, PrintWriter}

import org.apache.spark.sql.cassandra.CassandraSQLContext
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType}
import org.apache.spark.{SparkContext, SparkConf}
import org.apache.spark.SparkContext._

import scala.util.parsing.json.JSON

object SparkSQLMeasurement2 extends App {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "127.0.0.1")
  val sc = new SparkContext("local", "test", conf)

  val nano = 1000000
  val start = System.nanoTime()

  val cassandraCtx = new CassandraSQLContext(sc)
  cassandraCtx.setKeyspace("observepoint_leveled")

  val accounts = cassandraCtx.sql("select distinct account from tags where audit_run_id=83736").collect//83463
  //    println(accounts.count())
  //    accounts.collect() foreach println
  //
  //  println(accounts.first.getString(0))
  val writer = new PrintWriter(new File("spark_sql_summary.txt"))
  import cassandraCtx._

  val pages = cassandraCtx.sql("select id, url from pages where audit_run_id=83736").cache//83463

  accounts foreach { account =>
    val t0 = System.nanoTime()
    val account_str = account.getString(0)
    val tags = cassandraCtx.sql("select account, page_id, variables from tags where audit_run_id=83736 and account=" + account_str)//83463
    val joined = tags.join(pages, Inner).where('page_id === 'id)
    val result_schemaRDD = joined.filter(x=>x.getString(0)==account_str).map(x=>(x.getString(4),JSON.parseFull(x.getString(2)).get.asInstanceOf[Map[String, String]]))
      .flatMap(x => x._2.toList.map(y => (y._1, (Set(y._2), Set(x._1)))))
      .reduceByKey((x, y) => (x._1 ++ y._1, x._2 ++ y._2)).collect()
    result_schemaRDD foreach (x => writer.println("var: " + x._1 + "\t #values: " + x._2._1.size + "\t #pages: " + x._2._2.size))
    val duration = (System.nanoTime()-t0)/nano
    writer.println("############ account: " + account_str + "\t" + "duration: " + duration + "ms")
  }
  writer.close()
  val end = System.nanoTime()
  println("total time: " + (end-start)/nano)
}

