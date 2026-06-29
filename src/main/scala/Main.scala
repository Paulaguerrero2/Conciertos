import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object Main {

  def main(args: Array[String]): Unit = {

  // Crear la sesión de Spark
    val spark = SparkSession.builder()
      .appName("Concerts")
      .master("local[*]")
      .getOrCreate()

    // Leer los datos del CSV
    val rawData = readData(spark)

    // Limpiar texto:
    // quitar acentos (é → e)
    // quitar símbolos (&, †, [ ])
    val cleanTextData = cleanText(rawData)

    // Limpiar columna Year(s):
    // quedarse solo con el primer año (ej: 2023–2024 → 2023)
    // renombrar la columna a "Year"
    val finalData = cleanYear(cleanTextData)

    // Eliminar columna "Peak"
    val noPeakData = dropPeak(finalData)

    // Limpiar la columna "All Time Peak":
    // eliminar los valores entre corchetes (ej: 7[2] → 7)
    val allTimePeakCleaned = cleanAllTimePeak(noPeakData)

    // Renombrar la columna "Adjusted gross (in 2022 dollars)" a "Adjusted gross"
    val renamedData = renameAdjustedGross(allTimePeakCleaned)

    // crear la columna Diff gross
    val diffGrossData = createDiffGross(renamedData)

    // Calcular el total de Actual gross por cada artista
    val totalByArtist = totalActualGrossByArtist(diffGrossData)

    // Ordenar la información por Rank ascendente
    val orderedData = orderByRank(diffGrossData)

    // Ordenar por Total actual gross descendente
    val orderedTotal = orderByTotalGrossDesc(totalByArtist)

    // Mostrar resultado
    orderedTotal.show(false)

    spark.stop()
  }


  // FUNCION 1: leer CSV
  def readData(spark: SparkSession): DataFrame = {

    val data = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("src/main/resources/conciertos.csv")

    data
  }


  // FUNCION 2: limpiar texto
  def cleanText(df: DataFrame): DataFrame = {

    val noAccents = df
      .withColumn(
        "Artist",
        translate(col("Artist"), "áéíóúÁÉÍÓÚ", "aeiouAEIOU")
      )
      .withColumn(
        "Tour title",
        translate(col("Tour title"), "áéíóúÁÉÍÓÚ", "aeiouAEIOU")
      )

    val cleanData = noAccents
      .withColumn(
        "Artist",
        regexp_replace(col("Artist"), "[^a-zA-Z0-9 ]", "")
      )
      .withColumn(
        "Tour title",
        regexp_replace(col("Tour title"), "[^a-zA-Z0-9 ]", "")
      )

    cleanData
  }


  // FUNCION 3: limpiar año
  def cleanYear(df: DataFrame): DataFrame = {

    val yearCleaned = df.withColumn("Year",
      split(col("Year(s)"), "–").getItem(0)
    )

    val finalData = yearCleaned.drop("Year(s)")

    finalData
  }


  // FUNCION 4: borrar columna Peak
  def dropPeak(df: DataFrame): DataFrame = {

    val result = df.drop("Peak")

    result
  }


  // FUNCION 5: limpiar columna All Time Peak
  def cleanAllTimePeak(df: DataFrame): DataFrame = {

    val cleaned = df.withColumn(
      "All Time Peak",
      regexp_replace(col("All Time Peak"), "\\[.*?\\]", "")
    )

    cleaned
  }


  // FUNCION 6: renombrar columna Adjusted gross
  def renameAdjustedGross(df: DataFrame): DataFrame = {

    val columnName = df.columns.find(_.toLowerCase.contains("adjusted")).get

    val renamed = df.withColumnRenamed(
      columnName,
      "Adjusted gross"
    )

    renamed
    }


  // FUNCION 7: crear columna Diff gross

  def createDiffGross(df: DataFrame): DataFrame = {

    val actualCol = df.columns.find(_.contains("Actual")).get
    val adjustedCol = df.columns.find(_.contains("Adjusted")).get

    val result = df

      // limpiar Actual
      .withColumn(
        actualCol,
        regexp_replace(col(actualCol), "[$,]", "").cast("double")
      )

      // limpiar Adjusted
      .withColumn(
        adjustedCol,
        regexp_replace(col(adjustedCol), "[$,]", "").cast("double")
      )

      // crear Diff
      .withColumn(
        "Diff gross",
        col(adjustedCol) - col(actualCol)
      )

    result
  }


  // FUNCION 8: total de ingresos por artista
  def totalActualGrossByArtist(df: DataFrame): DataFrame = {

    val actualCol = df.columns.find(_.contains("Actual")).get

    val result = df
      .groupBy("Artist")
      .agg(
        sum(col(actualCol)).alias("Total actual gross")
      )

    result
  }


  // FUNCION 9: ordenar los datos por Rank ascendente
  def orderByRank(df: DataFrame): DataFrame = {

    val result = df.orderBy(col("Rank").asc)

    result
  }


  // FUNCION 10: ordenar por Total actual gross descendente
  def orderByTotalGrossDesc(df: DataFrame): DataFrame = {

    val result = df.orderBy(col("Total actual gross").desc)

    result
  }

}