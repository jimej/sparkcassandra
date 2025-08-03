import java.io.{File, PrintWriter}

import org.apache.spark.{SparkContext, SparkConf}

import scala.util.parsing.json.JSON

import com.datastax.spark.connector._
import org.apache.spark._
import java.io._
import scala.util.parsing.json._

/**
 * Created by jimlu on 4/30/15.
 */
object NewRun extends  App {

  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55")
  //  conf.addJars()
  val sc = new SparkContext("local[4]", "test", conf)
  // val rdd = sc.cassandraTable("observepoint_leveled", "audit_tag_account_summaries").where("account=?", "UA-12825753-21")
  val rdd = sc.cassandraTable("observepoint_leveled", "audit_tag_account_summaries").filter(x=>x.getString("account")== "UA-12825753-21")



  //tags table
  val rdd_tags = sc.cassandraTable("observepoint_leveled", "tags").where("audit_run_id=?", 83736).filter(x=>x.getString("account")== "107098409") //83736
  val maps = rdd_tags.map(x => JSON.parseFull(x.getString("variables")).get.asInstanceOf[Map[String,String]])

  //print maps
  // println(maps.reduce((x,y)=> x ++ y))

  //find all variables
  val all_v_set = maps.map(x=>x.keys).reduce((x,y)=>x ++ y);
  println(all_v_set)

  //find counts for each variable
  // val var_counts = maps.groupByKey().reduceByKey((x,y)=>x++y);
  // println(var_counts)


  val maps_WithPageId = rdd_tags.map(x => (x.getString("page_id"), JSON.parseFull(x.getString("variables")).get.asInstanceOf[Map[String,String]]))
  println(maps_WithPageId.first)

  println(maps_WithPageId.map(x=>Set(x._1)).reduce((x,y)=> x ++ y).size)

  val lst = maps_WithPageId.map(x=>x._2.toList.map(y=> (y._1, (Set(y._2), Set(x._1)))))
  //println(maps_WithPageId.map(x=>x._2.toList.map(y=> (y._1, (Set(y._2), Set(x._1))))).first)
  val bk_2_map = lst.map(x=>Map(x:_*))
  println(bk_2_map.first)
  val map_res = bk_2_map.reduce((x,y)=> x ++ y.map{case(m,(n,p))=>m->(n ++ x.getOrElse(m, (Set(), Set()))._1, p ++ x.getOrElse(m, (Set(), Set()))._2)})
  map_res foreach(z=>println("var: " + z._1 + "\t distinct values: " + z._2._1.size + "\t pages present: " + z._2._2.size))

}
