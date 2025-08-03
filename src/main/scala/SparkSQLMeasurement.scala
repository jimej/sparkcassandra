/**
 * Created by jimlu on 5/6/15.
 */

import java.io.{File, PrintWriter}
//import TestImport2._
import org.apache.spark.sql.cassandra.CassandraSQLContext
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType}
import org.apache.spark.{SparkContext, SparkConf}
import org.apache.spark.SparkContext._

import scala.util.parsing.json.JSON

object SparkSQLMeasurement extends App {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55")
//     .set("spark.executor.memory", "384m").set("spark.driver.memory", "384m")
//     .set("spark.default.parallelism", "4")
//     .set("spark.reducer.maxMbInFlight", "16")
  val sc = new SparkContext("local", "test", conf)

  val nano = 1000000
  val start = System.nanoTime()
//  println("$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$" + conf.get("spark.executor.memory") + " " + conf.get("spark.driver.memory"))

  val cassandraCtx = new CassandraSQLContext(sc)
//  cassandraCtx.setConf("spark.sql.shuffle.partitions", "800")
  cassandraCtx.setKeyspace("observepoint_leveled")

  val accounts = cassandraCtx.sql("select distinct account from tags where audit_run_id=83736").collect//83463, 83736

  val writer = new PrintWriter(new File("spark_sql_summary.txt"))
  import cassandraCtx._
  val tags = cassandraCtx.sql("select account, page_id, variables from tags where audit_run_id=83736")//83463

  val pages = cassandraCtx.sql("select id, url from pages where audit_run_id=83736")//83463

  val joined = tags.join(pages, Inner).where('page_id === 'id).cache //joined.repartition; joined.getPartitions
//  println(joined.first().getString(0) + " " + joined.first().getString(1) + " " + joined.first().getString(2)+ " " + joined.first().getString(3)+ " " + joined.first().getString(4) )

  accounts foreach { account  =>
    val t0 = System.nanoTime()
    val account_str = account.getString(0)
    val result_schemaRDD = joined.filter(x => x.getString(0) == account_str).map(x => (x.getString(4), JSON.parseFull(x.getString(2)).get.asInstanceOf[Map[String, String]]))
      .flatMap(x => x._2.toList.map(y => (y._1, (Set(y._2), Set(x._1)))))
      .reduceByKey((x, y) => (x._1 ++ y._1, x._2 ++ y._2)).collect()
    result_schemaRDD foreach (x => writer.println("var: " + x._1 + "\t #values: " + x._2._1.size + "\t #pages: " + x._2._2.size))
    val duration = (System.nanoTime() - t0) / nano
    writer.println("############ account: " + account_str + "\t" + "duration: " + duration + "ms")
  }

  writer.close()
  val end = System.nanoTime()
  println("total time: " + (end-start)/nano) //for 83736: 27; for 83463: 421
//  println(helloService)
}
