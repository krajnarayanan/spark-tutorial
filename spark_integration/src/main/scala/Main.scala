import org.apache.spark.sql.{SparkSession, DataFrame}
//import com.databricks.connect.DatabricksSession
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import java.time.LocalDate
import java.io.File
//import com.google.protobuf.compiler.PluginProtos.CodeGeneratorResponse.File
//accss key AKIA6GBME5L3FT5TZRAJ
//secret key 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

object Main  {
  def main(args: Array[String]):Unit = {
    println("Hello, World!")
    // val spark = SparkSession.builder()
    // //.appName("Spark-v")
    // //.master("local[*]")
    // .master("spark://172.19.0.3:7077")
    // .getOrCreate()


    // val spark = SparkSession.builder
    //   .appName("S3ReadExample")
    //    .master("spark://172.19.0.3:7077")
    //    //.master("local[*]")
    //   .config("spark.hadoop.fs.s3a.access.key", "AKIA6GBME5L3FT5TZRAJ")
    //   .config("spark.hadoop.fs.s3a.secret.key", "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")
    //    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    //   .getOrCreate()


  val spark: SparkSession = SparkSession.builder()
       //.master("spark://172.25.0.2:7077")
      .master("local[*]")
        .appName("SparkByExamples.com")
        .getOrCreate()
  // // Replace Key with your AWS account accesskey (You can find this on IAM 
  spark.sparkContext
      .hadoopConfiguration
      .set("fs.s3a.access.key", "AKIA6GBME5L3FT5TZRAJ")
  // Replace Key with your AWS secret key (You can find this on IAM 
  spark.sparkContext
      .hadoopConfiguration
      .set("fs.s3a.secret.key", "UucSO73GpEQ4Z7RTYAwfdf9iB4l8wJl3LGVCZHBc")
  spark.sparkContext
      .hadoopConfiguration
      .set("fs.s3a.endpoint", "s3.amazonaws.com")


val schema = StructType(
      Seq(
        StructField("AirportCode", StringType, false),
        StructField("Date", DateType, false),
        StructField("TempHighF", IntegerType, false),
        StructField("TempLowF", IntegerType, false)
      )
    )

    val data = Seq(
      ( "BLI", LocalDate.of(2021, 4, 3), 52, 43 ),
      ( "BLI", LocalDate.of(2021, 4, 2), 50, 38),
      ( "BLI", LocalDate.of(2021, 4, 1), 52, 41),
      ( "PDX", LocalDate.of(2021, 4, 3), 64, 45),
      ( "PDX", LocalDate.of(2021, 4, 2), 61, 41),
      ( "PDX", LocalDate.of(2021, 4, 1), 66, 39),
      ( "SEA", LocalDate.of(2021, 4, 3), 57, 43),
      ( "SEA", LocalDate.of(2021, 4, 2), 54, 39),
      ( "SEA", LocalDate.of(2021, 4, 1), 56, 41)
    )

    val temps = spark.createDataFrame(data).toDF(schema.fieldNames: _*)
    temps.show()

    //     val df = spark.read.csv("s3a://k.rajnarayanan.spark/AAPL.csv")
    // df.printSchema()
    // df.show(false)


// val textFile = spark.read.csv("s3a://sparkour-data/myfile.txt")
    // val abs_path = new File("/home/raj/src/spark/scala/spark-with-scala-yt/data/AAPL.csv")

    // printf(abs_path.getName())
  
  val s3Path = "s3a://k.rajnarayanan.spark/AAPL.csv"
    val df = spark.read
      //.format("csv")
      .option("header", "true") // If your CSV has a header row
      .option("inferSchema", "true") // To automatically infer schema
      .csv(s3Path)
      df.show()

    // val df:DataFrame = spark.read
    // .option("header", value = true)
    // .option("inferSchema", value = true)
    // .csv("https://s3.us-east-1.amazonaws.com/k.rajnarayanan.spark/AAPL.csv")
    // df.show()
    // df.printSchema()
    // df.select("date", "Open", "low").show()

  }
}