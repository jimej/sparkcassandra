/**
 * Created by jimlu on 5/6/15.
 */

import java.io.{File, PrintWriter}

import org.apache.spark.sql.cassandra.CassandraSQLContext
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType}
import org.apache.spark.sql.catalyst.plans
import org.apache.spark.{SparkContext, SparkConf}
import org.apache.spark.sql.hive.HiveContext._
import org.apache.spark.sql.catalyst.expressions._

object SparkSQL extends App {

  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55")
  val sc = new SparkContext("local", "test", conf)

  val cassandraCtx = new CassandraSQLContext(sc)
  cassandraCtx.setKeyspace("observepoint_leveled")

  cassandraCtx.sql("select * from pages where status=404 limit 10").collect foreach println

//not working  cassandraCtx.sql("select observepoint_leveled.tags.variables, observepoint_leveld.pages.url from observepoint_leveled.tags where observepoint_leveled.tags.audit_run_id=83736 join observepoint_leveld.pages on  observepoint_leveled.tags.page_id=observepoint.leveled.pages.id limit 10").collect foreach println
  cassandraCtx.sql("select variables from tags where audit_run_id=83736 and tag_id=119 limit 10").collect foreach println

//not working  cassandraCtx.sql("select * from tags t where t.audit_run_id=83736 join pages p on t.page_id=p.id  limit 10").collect foreach println

  val start = System.nanoTime()
  import cassandraCtx._
  val writer = new PrintWriter(new File("spark_sql.txt"))
  val result_schemaRDD = cassandraCtx.sql("select page_id, variables from tags where audit_run_id=83463").join(cassandraCtx.sql("select id, url from pages where audit_run_id=83463"), Inner).where('page_id === 'id).cache

  result_schemaRDD.collect foreach writer.println
  val end = System.nanoTime()
  writer.close()
  println("total time: " + (end-start)/1000000 + "\t counts: " + result_schemaRDD.count()) //32965 ms; counts 190635


}