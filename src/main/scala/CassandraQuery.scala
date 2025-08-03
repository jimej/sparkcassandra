/**
 * Created by jimlu on 4/29/15.
 */
import com.datastax.spark.connector._
import org.apache.spark._
import java.io._
import scala.util.parsing.json._
//import SparkContext._

object CassandraQuery extends App {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "127.0.0.1")
  //  conf.addJars()
  val sc = new SparkContext("local[4]", "test", conf)
  // val rdd = sc.cassandraTable("observepoint_leveled", "audit_tag_account_summaries").where("account=?", "UA-12825753-21")
  val rdd = sc.cassandraTable("observepoint_leveled", "audit_tag_account_summaries").filter(x=>x.getString("account")== "UA-12825753-21")
  /*
    println(rdd.count)
    println(rdd.first)
    println(rdd.first.getString("account"))
    println(rdd.first.getMap[String, String]("unique_variable_values"))
    println(rdd.first.getMap[String, Int]("pages_per_variable"))
  */
  val values = rdd.first.getMap[String, String]("unique_variable_values")
  val counts = rdd.first.getMap[String, Int]("pages_per_variable")
  //counts.keys foreach(key => println(key + "\t" + counts(key) + "\t" + values(key)))

  val writer = new PrintWriter(new File("output.txt"))
  counts.keys foreach(key => writer.println(key + "\t" + counts(key) + "\t" + values(key)))
  writer.close


  //tags table
  val rdd_tags = sc.cassandraTable("observepoint_leveled", "tags").where("audit_run_id=?", 83736).filter(x=>x.getString("account")== "UA-12825753-21") //83736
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
  // println(bk_2_map.reduce((x,y)=> x ++ y.map{case(m,(n,p))=>m->(n ++ x.getOrElse(m, (Set(), Set()))._1, p ++ x.getOrElse(m, (Set(), Set()))._2)}))

  val mem_check_tags = sc.cassandraTable("observepoint_leveled", "tags")
  import org.apache.spark.storage.StorageLevel._
//  mem_check_tags.persist(MEMORY_ONLY) //equivalent to cache()
  //timeout println(mem_check_tags.count())
  val mem_check_pages=sc.cassandraTable("observepoint_leveled", "pages")
  mem_check_pages.persist(DISK_ONLY)

  println(mem_check_pages.getStorageLevel)
  println(mem_check_pages.first())
  //println(mem_check_pages.collect().length)//timeout
//  println(mem_check_pages.filter(x=>x.getInt("audit_run_id")==83736).first)//timeout
  //println(mem_check_pages.filter(x=>x.getInt("auto_run_id")==mem_check_pages.first.getInt("auto_run_id")).count())//timeout

  //count
  val count_rdd = sc.cassandraTable("observepoint_leveled", "pages").where("audit_run_id=?", 83463) //83736
  println(count_rdd.count())
  println(sc.cassandraTable("observepoint_leveled", "pages").where("audit_run_id=?", mem_check_pages.first().getInt("audit_run_id")).count())
  println(sc.cassandraTable("observepoint_leveled", "tags").limit(200000).where("audit_run_id=?", 83463).count())//has 190635 rows

  println(mem_check_tags.getPartitions.length)

//  mem_check_tags.map(x=>(x.getInt("audit_run_id"),x)).groupBy
//  println(mem_check_tags.groupBy(x=>x.getInt("audit_run_id")).map(x=>(x._1, x._2.size)).max())
//  val z:(Int, Int)=mem_check_tags.groupBy(x=>x.getInt("audit_run_id")).map(x=>(x._1, x._2.size)).cache().reduce((x,y)=>if(x._2>y._2)x else y) //timeout
//  println(z._1+":"+z._2)
  val zz=mem_check_tags.take(1000).groupBy(x=>x.getInt("audit_run_id")).map(x=>(x._1, x._2.size))
  println(zz)

}