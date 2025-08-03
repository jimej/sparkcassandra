import java.net.URL

import org.apache.poi.ss.usermodel.Cell
import org.apache.spark.{SparkContext, SparkConf}
import com.datastax.spark.connector._
//import org.apache.spark._
import java.io._
import scala.util.parsing.json._
import org.apache.spark.SparkContext._

//for writing to excel
import org.apache.poi.xssf.usermodel._
//for reading from excel, use WorkbookFactory from org.apache.poi.ss.usermodel._

/**
 * Created by jimlu on 5/12/15.
 * this does not rely on SparkSQL
 */
object SparkCassandraQueries {
  def main(args: Array[String]) {
    val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55").setAppName("spark reports").setMaster("local")
    val sc = new SparkContext(conf)

    val start = System.nanoTime()
    val writer = new PrintWriter(new File("spark_cassandra_queries.txt"))

    val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(2500).where("audit_run_id=?", 83736).cache()// and tag_id=? requires indexed columns
    val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(2500).where("audit_run_id=?", 83736).cache()

    val workbook = new XSSFWorkbook

    //find all account and associated variables
    writer.println("^^^^^^^^^^^^ find all accounts and variables associated with each account")
    val acct_variables = tags.select("account", "variables").map(x=>(x.getString(0), JSON.parseFull(x.getString(1)).get.asInstanceOf[Map[String, String]].keys))
      .reduceByKey((x,y)=>x++y).map(x=>(x._1, x._2.mkString(","))).collect
    acct_variables foreach writer.println

    val excel_account_variables = workbook.createSheet("account and associated variables")
    var row = excel_account_variables.createRow(0)
    var cell0 = row.createCell(0); cell0.setCellType(Cell.CELL_TYPE_STRING); cell0.setCellValue("account")
    var cell1 = row.createCell(1); cell1.setCellType(Cell.CELL_TYPE_STRING); cell1.setCellValue("variables")
    acct_variables.view.zipWithIndex foreach { x=>
      row = excel_account_variables.createRow(x._2 + 1)
      cell0 = row.createCell(0); cell0.setCellType(Cell.CELL_TYPE_STRING); cell0.setCellValue(x._1._1)
      cell1 = row.createCell(1); cell1.setCellType(Cell.CELL_TYPE_STRING); cell1.setCellValue(x._1._2)
    }

   //testing view Int as String
    println("$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$: even though tag_id is Int, can use getString")
    println(tags.select("tag_id").filter(x=>x.getString("tag_id")=="119").map(x=>Set(x.getString("tag_id"))).reduce((x,y) => x++y))

    //find all distinct tags
    writer.println("^^^^^^^^^^^^ find distinct tags in an audit run")
    writer.println(tags.select("tag_id").map(x=>Set(x.getInt("tag_id"))).reduce((x,y) => x++y))

    //find duplicate tags
    writer.println("^^^^^^^^^^^^  find duplicates")
    val duplicates = tags.select("page_id", "tag_id", "duplicate").filter(x=>x.getInt("duplicate")>=0).keyBy(x=>x.getString("page_id")).join(pages.select("id", "url").keyBy(x=>x.getString("id"))) //filter can be replaced by getInt(2)
      //.filter(x=>x._2._1.getInt(2)>=1) //works to filter duplicate
      .map(x=>(x._2._1.getInt(1), x._2._2.getString(1))).collect
    duplicates foreach writer.println

    //
    writer.println("^^^^^^^^^^^^  variable set, matched with regexq")
    val matched_sorted = tags.select("page_id", "variables", "tag_id").filter(x=>x.getInt("tag_id")==119).keyBy(x=>x.getString("page_id")).join(pages.select("id", "status", "url").keyBy(x=>x.getString("id")))
         .map(x=>(x._2._2.getString(2), x._2._2.getInt(1), JSON.parseFull(x._2._1.getString(1)).get.asInstanceOf[Map[String, String]])).filter(x=> !x._3.get("cd7").isEmpty && !x._3.get("cd12").isEmpty &&x._3.get("cd12").get.matches("UT|CA|WA")).sortBy(x=>(new URL(x._1).getHost,x._2)).collect
    matched_sorted foreach writer.println

    val excel_matched_sorted = workbook.createSheet("sorted matched - url, status, variables") //can not have : in the sheet name
    row = excel_matched_sorted.createRow(0)
    cell0 = row.createCell(0); cell0.setCellType(Cell.CELL_TYPE_STRING); cell0.setCellValue("url")
    cell1 = row.createCell(1); cell1.setCellType(Cell.CELL_TYPE_NUMERIC); cell1.setCellValue("status")
    var cell2 = row.createCell(2); cell2.setCellType(Cell.CELL_TYPE_STRING); cell2.setCellValue("variables")
    matched_sorted.view.zipWithIndex foreach {x=>
      row = excel_matched_sorted.createRow(x._2 + 1)
      cell0 = row.createCell(0); cell0.setCellType(Cell.CELL_TYPE_STRING); cell0.setCellValue(x._1._1)
      cell1 = row.createCell(1); cell1.setCellType(Cell.CELL_TYPE_NUMERIC); cell1.setCellValue(x._1._2)
      cell2 = row.createCell(2); cell2.setCellType(Cell.CELL_TYPE_STRING); cell2.setCellValue(new JSONObject(x._1._3).toString())
    }


    writer.close()

    val excelOut = new FileOutputStream("spark_cassandra_queries.xlsx")
    workbook.write(excelOut)
    excelOut.close()
  }
}
