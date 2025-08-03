name := "SparkWork"

version := "1.0"

scalaVersion := "2.10.4"

libraryDependencies += "com.datastax.spark" %% "spark-cassandra-connector" % "1.2.0-rc3"

libraryDependencies += "org.apache.spark" %% "spark-core" % "1.2.1"

libraryDependencies += "org.apache.spark" %% "spark-hive" % "1.2.1"

libraryDependencies += "org.apache.poi" % "poi" % "3.11"

libraryDependencies += "org.apache.poi" % "poi-ooxml" % "3.11"

//for spray, json only, see JsonModel.scala
libraryDependencies += "io.spray" %%  "spray-json" % "1.3.2"
//for spray, evaluate expresions, see JsonModel.scala

libraryDependencies += "com.twitter" %% "util-eval" % "6.24.0"

libraryDependencies += "org.json4s" %% "json4s-jackson" % "3.2.11"