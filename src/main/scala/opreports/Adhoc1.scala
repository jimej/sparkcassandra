package opreports

import com.twitter.util.Eval
import org.apache.spark.{SparkContext, SparkConf}

import org.json4s.jackson.JsonMethods._
import org.json4s.Xml.{toJson, toXml}

import scala.xml.{NodeSeq}

import OpJsonProtocol._
import spray.json._

import com.datastax.spark.connector._

/**
* Created by jimlu on 5/27/15.
*/

/*  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55").setAppName("spark reports").setMaster("yarn-cluster")
            .set("spark.executor.memory", "384m").set("spark.driver.memory", "384m")
  val sc = new SparkContext(conf) with Serializable
*/
object Adhoc1 extends Serializable {

  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "127.0.0.1").setAppName("spark reports").setMaster("local")
    .set("spark.executor.memory", "384m").set("spark.driver.memory", "384m")
  val sc = new SparkContext(conf) with Serializable
  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(2500)
  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(2500)

  val eval = new Eval with Serializable;
  def main(args:Array[String]) = {
        val json = compact(toJson(eval[NodeSeq]("<root><tags>page_id,tag_id,account,variables,valid</tags>, <pages>id,status,url</pages>, <rt><run_id>83736</run_id><t><logic>or</logic><left><colVar>pages</colVar><name>status</name><bi>==</bi><value>200</value></left><right><logic>and</logic><left><colVar>tags</colVar><name>tag_id</name><bi>==</bi><value>119</value></left><right><colVar>tags</colVar><name>valid</name><bi>==</bi><value>true</value></right></right></t></rt></root>")))
//    val json = compact(toJson(eval[NodeSeq]("<root><tags>page_id,tag_id,account,variables,valid</tags><pages>id,status,url</pages><rt><logic>or</logic><left><run_id>83736</run_id><t><logic>or</logic><left><colVar>pages</colVar><name>status</name><bi>==</bi><value>200</value></left><right><logic>and</logic><left><colVar>tags</colVar><name>tag_id</name><bi>==</bi><value>119</value></left><right><colVar>tags</colVar><name>valid</name><bi>==</bi><value>true</value>\n\t\t\t\t\t\t</right>\n\t\t\t\t\t</right>\n\t\t\t\t</t>\n\t\t\t</left>\n\t\t\t<right>\n\t\t\t\t<logic>or</logic>\n\t\t\t\t<left>\n\t\t\t\t\t<run_id>83463</run_id>\n\t\t\t\t\t<t>\n\t\t\t\t\t\t<logic>or</logic>\n\t\t\t\t\t\t<left>\n\t\t\t\t\t\t\t<colVar>pages</colVar>\n\t\t\t\t\t\t\t<name>status</name>\n\t\t\t\t\t\t\t<bi>==</bi>\n\t\t\t\t\t\t\t<value>200</value>\n\t\t\t\t\t\t</left>\n\t\t\t\t\t\t<right>\n\t\t\t\t\t\t\t<logic>and</logic>\n\t\t\t\t\t\t\t<left>\n\t\t\t\t\t\t\t\t<colVar>tags</colVar>\n\t\t\t\t\t\t\t\t<name>tag_id</name>\n\t\t\t\t\t\t\t\t<bi>==</bi>\n\t\t\t\t\t\t\t\t<value>119</value>\n\t\t\t\t\t\t\t</left>\n\t\t\t\t\t\t\t<right>\n\t\t\t\t\t\t\t\t<colVar>tags</colVar>\n\t\t\t\t\t\t\t\t<name>valid</name>\n\t\t\t\t\t\t\t\t<bi>==</bi>\n\t\t\t\t\t\t\t\t<value>true</value>\n\t\t\t\t\t\t\t</right>\n\t\t\t\t\t\t</right>\n\t\t\t\t\t</t>\n\t\t\t\t</left>\n\t\t\t\t<right>\n\t\t\t\t\t<run_id>83463</run_id>\n\t\t\t\t\t<t>\n\t\t\t\t\t\t<logic>or</logic>\n\t\t\t\t\t\t<left>\n\t\t\t\t\t\t\t<colVar>pages</colVar>\n\t\t\t\t\t\t\t<name>status</name>\n\t\t\t\t\t\t\t<bi>==</bi>\n\t\t\t\t\t\t\t<value>200</value>\n\t\t\t\t\t\t</left>\n\t\t\t\t\t\t<right>\n\t\t\t\t\t\t\t<logic>and</logic><left><colVar>tags</colVar><name>tag_id</name><bi>==</bi><value>119</value></left><right><colVar>tags</colVar><name>valid</name><bi>==</bi><value>true</value></right></right></t></right></right></rt></root>")))
    val composite = json.parseJson.convertTo[QueryRoot].queries.query_list(0)

    import Parser._
    Parser1.parse(composite).collect() foreach println
    // Parser.parse(composite) foreach println
    println("success")

  }
}

/* input to rabbit mq
{"root":{"tags":"page_id,tag_id,account,variables,valid","pages":"id,status,url","rt":{
            "run_id":83736,"t":{"logic":"or","left":{"colVar":"pages", "name":"status","bi":"==","value":"200"},"right":{ "logic":"and", "left":{"colVar":"tags","name":"tag_id","bi":"==","value":"119"}, "right":{"colVar":"tags","name":"valid","bi":"==","value":"true"}}}}}}
*/