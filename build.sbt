//ThisBuild / scalaVersion := "2.12.15"
//
//lazy val root = (project in file("."))
//  .settings(
//    name := "Conciertos"
//  )
//
//version := "0.1"
//scalaVersion := "2.12.15"
//libraryDependencies ++= Seq(
//  "org.apache.spark" %% "spark-core" % "3.3.0",
//  "org.apache.spark" %% "spark-sql" % "3.3.0"
//)

import scala.collection.immutable.Seq

ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.12.15"

lazy val root = (project in file("."))
  .settings(
    name := "Conciertos"
  )
version := "0.1"
scalaVersion := "2.12.15"
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.3.0",
  "org.apache.spark" %% "spark-sql" % "3.3.0"
)
