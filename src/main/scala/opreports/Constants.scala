package opreports

import org.apache.spark.{SparkContext, SparkConf}
import com.datastax.spark.connector._


/**
 * Created by jimlu on 5/27/15.
 */
object Constants {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "127.0.0.1").setAppName("spark reports").setMaster("local")
  val sc = new SparkContext(conf)
  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(2500)
  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(2500)
}
