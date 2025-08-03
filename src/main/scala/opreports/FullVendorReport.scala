package opreports

/**
 * Created by jimlu on 5/27/15.
 */


import com.datastax.spark.connector._
import org.apache.spark.SparkContext._

import opreports._
import scala.util.parsing.json.JSON
//query: type, sortBy, list of run_ids, list of accounts
object FullVendorReport {
  val sc = SummaryReports.sc
  val tags = SummaryReports.tags
  val pages = SummaryReports.pages

  def processQuery(report:FullVendor, acct:String) = {
    val reportId = report.reportId
    val accts = report.accts.split(",")
    val runs = report.runIds.split(",").toList.map (x=>x.toInt)
    processQuery2(runs, accts:_*) //foreach println
      .saveAsTextFile("hdfs://10.2.1.159:8020/user/test/" + acct + "/precomputed/" + reportId)
  }

  def processQuery2(runs:List[Int], accts:String*) = {
    val vars = getVariables(runs, accts:_*).toSeq.sorted
    val colNames = sc.parallelize(Seq[Seq[String]](tags.selectedColumnNames ++ pages.selectedColumnNames ++ vars)).map(x=> x.mkString("\t"))
    val colValues = (for(run<- runs) yield getReport(run, accts:_*)).reduce((x,y) => x.union(y)) map (x => x._1 + "\t" + x._2
      + "\t" + vars.map(y =>x._3.get(y).getOrElse("")).mkString("\t")) // tabMap(vars, x._3))
    colNames.union(colValues)
  }
  private def getVariables(runs:List[Int], accts:String*):Set[String] = {
    (for(runId <- runs) yield getVariablesForSingleRun(runId, accts:_*)) .reduce((x,y) => x.union(y)).reduce((x,y)=>x++y)
  }
  private def getVariablesForSingleRun(runId:Int, accts:String*) = {
    tags.where("audit_run_id=?", runId).select("account", "variables").filter(x=>accts.contains(x.getString("account")))//.joinWithCassandraTable("observepoint-leveled", "pages") //ColumnSelector
      .map(x=>JSON.parseFull(x.getString("variables")).get.asInstanceOf[Map[String, String]].keys.toSet).union(sc.parallelize(Seq[Set[String]](Set())))
  }
  private def getReport(runId:Int, accts:String*) = {
    tags.where("audit_run_id=?", runId).filter(x=>accts.contains(x.getString("account"))).keyBy(x=>x.getString("page_id")).join(pages.where("audit_run_id=?", runId).keyBy(x=>x.getString("id")))//.select("id", "status", "url")
      .map(x=>(x._2._1.columnValues.mkString("\t"), x._2._2.columnValues.mkString("\t"), JSON.parseFull(x._2._1.getString("variables")).get.asInstanceOf[Map[String, String]]))
  }
  /*  private def tabMap(vars:List[String], map:Map[String,String]) = {
      vars.map(x=> map.get(x).getOrElse("null")).mkString("\t")
    }
  */
  //is there a way to aggregate variables in one step
  def processQuery3(runIds:List[Int]) = {
    (for(runId <- runIds) yield tags.where("audit_run_id=?", runId).keyBy(x=>x.getString("page_id")).join(pages.keyBy(x=>x.getString("id"))))
      .reduce((x,y) => x.union(y))
      .map(x=>(x, JSON.parseFull(x._2._1.getString(1)).get.asInstanceOf[Map[String, String]]))
  }
}
