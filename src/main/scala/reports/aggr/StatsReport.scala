package reports.aggr

/**
 * Created by jimlu on 6/9/15.
 */
import org.apache.spark.SparkContext._

import reports.common._
import scala.util.parsing.json.JSON

object StatsReport extends Serializable {
  val sc = Main.sc
  val tags = Main.tags

  def processQuery(stats:SummaryStats, acct:String) = {
    val reportId = stats.reportId
    val runId = stats.runId
    processSingleRun(runId)
      .saveAsTextFile("hdfs://10.2.1.159:8020/user/test/" + acct + "/precomputed/" + reportId)
  }

  def processSingleRun(runId:String) = {
    tags.where("audit_run_id=?", runId.toInt)
      .map(x=>(x.getString("account"), x.getString("page_id"), JSON.parseFull(x.getString("variables")).get.asInstanceOf[Map[String, String]]))
      .flatMap(x => x._3.toList.map(y => ((x._1,y._1), (Set(y._2), Set(x._2)))))
      .reduceByKey((x, y) => (x._1 ++ y._1, x._2 ++ y._2))
      .sortBy(x=>(x._1._1, x._1._2))
      .map(x=> x._1._1 + "\t" + x._1._2 + "\t" + x._2._1.size + "\t" + x._2._2.size)
  }


}
