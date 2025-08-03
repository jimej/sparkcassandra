/**
 * Created by jimlu on 5/8/15.
 */

import java.io.{File, PrintWriter}
import org.apache.spark.sql.cassandra.CassandraSQLContext
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType}
import org.apache.spark.{SparkContext, SparkConf}
import org.apache.spark.SparkContext._
import java.net.URL

import scala.util.parsing.json.JSON

object AllQueries extends App {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55")
  val sc = new SparkContext("local", "test", conf)

  val nano = 1000000

  val cassandraCtx = new CassandraSQLContext(sc)
  cassandraCtx.setKeyspace("observepoint_leveled")

  val writer = new PrintWriter(new File("all_queries.txt"))

  var t0 = System.nanoTime()
  //accounts and their associated variables
  val variables = cassandraCtx.sql("select account, variables from tags where audit_run_id=83736")
    .map(x=>(x.getString(0), JSON.parseFull(x.getString(1)).get.asInstanceOf[Map[String, String]].keys))
    .reduceByKey((x,y)=>x++y).map(x=>(x._1, x._2.mkString(","))).collect
  var t1 = System.nanoTime()
  writer.println("collect account and their variables; time: " + (t1-t0)/nano)



  //find all disinct tags
  t0 = System.nanoTime()
  val tags = cassandraCtx.sql("select distinct tag_id from tags where audit_run_id=83736").collect
  t1 = System.nanoTime()
  tags foreach println
  writer.println("collect distinct tags; time: " + (t1-t0)/nano)

  //find all tags on each page
  import cassandraCtx._
  val tags_on_pages = cassandraCtx.sql("select page_id, tag_id from tags where audit_run_id=83736").join(cassandraCtx.sql("select id, url from pages where audit_run_id=83736"), Inner).where('page_id === 'id)
  val tags_summary = tags_on_pages.map(x=>(x.getString(3), Set(x.getInt(1)))).reduceByKey((x,y)=>x++y)
  tags_on_pages foreach println

  //find pages missing a given tag
  val pages_with_missing_tags = cassandraCtx.sql("select page_id, tag_id  from tags where audit_run_id=83736 and (tag_id not in (119, 1) or bytes > 5)").collect //select count(1) or count(*) works but not mixed with fields
  pages_with_missing_tags foreach println

  //find missing tag on a given page
  val tags_on_a_page = cassandraCtx.sql("select id, url from pages where audit_run_id=83736").filter(x=>x.getString(1)=="http://www.observepoint.com/blog/four-basics-tag-deployment").join(cassandraCtx.sql("select page_id, tag_id from tags where audit_run_id=83736"), Inner).where('id==='page_id).collect()
  tags_on_a_page foreach println

  //duplicate tags
  val duplicate_tags = cassandraCtx.sql("select page_id, tag_id, duplicate from tags where audit_run_id=83736").join(cassandraCtx.sql("select id, url from pages where audit_run_id=83736"), Inner).where('page_id === 'id).collect()
  duplicate_tags foreach println

  val reg_tags = cassandraCtx.sql("select page_id, variables from tags where audit_run_id=83736 and tag_id = 119").join(cassandraCtx.sql("select id, status, url from pages where audit_run_id=83736"), Inner).where('page_id === 'id)
  //could have duplicates
  t0 = System.nanoTime()
  val sorted_matched = reg_tags.map(x=>(x.getString(4), x.getInt(3), JSON.parseFull(x.getString(1)).get.asInstanceOf[Map[String, String]])).filter(x=> !x._3.get("cd7").isEmpty && !x._3.get("cd12").isEmpty &&x._3.get("cd12").get.matches("UT|CA|WA")).sortBy(x=>(new URL(x._1).getHost,x._2)).collect
  sorted_matched foreach println
  t1= System.nanoTime()
  println("regex matching total time: " + (t1-t0)/nano)
  writer.close
}
