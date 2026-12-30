package com.phenom

import java.io.InputStream
import java.util.Properties

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object MskToS3Job {
  def main(args: Array[String]): Unit = {
    val properties = loadProperties()

    val bootstrapServers = properties.getProperty("bootstrap.servers")
    val topic = properties.getProperty("topic")
    val bucket = properties.getProperty("staging.bucket")
    val targetSchema = properties.getProperty("target.schema", "public")
    val targetTable = properties.getProperty("target.table", "employee")
    val startingOffsets = properties.getProperty("starting.offsets", "latest")
    val checkpointLocation = properties.getProperty(
      "checkpoint.location",
      s"s3a://$bucket/checkpoints/$targetTable"
    )

    val spark = SparkSession.builder()
      .appName("MSK to Redshift staging")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    val source = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrapServers)
      .option("subscribe", topic)
      .option("startingOffsets", startingOffsets)
      .option("failOnDataLoss", "false")
      .load()

    val payload = col("value").cast("string")
    val records = source
      .select(payload.as("_payload"))
      .filter(col("_payload").isNotNull)
      .withColumn("_schema", lit(targetSchema))
      .withColumn("_table", lit(targetTable))
      .withColumn(
        "_raw",
        concat(
          lit("{\"_schema\":\""),
          lit(targetSchema),
          lit("\",\"_table\":\""),
          lit(targetTable),
          lit("\","),
          regexp_replace(
            regexp_replace(col("_payload"), "^\\s*\\{", ""),
            "\\}\\s*$",
            ""
          ),
          lit("}")
        )
      )
      .select(col("_raw").as("value"))

    records.writeStream
      .format("text")
      .option("checkpointLocation", checkpointLocation)
      .option("path", s"s3a://$bucket/raw")
      .outputMode("append")
      .trigger(org.apache.spark.sql.streaming.Trigger.ProcessingTime("30 seconds"))
      .start()
      .awaitTermination()
  }

  private def loadProperties(): Properties = {
    val properties = new Properties()
    val stream: InputStream = getClass
      .getClassLoader
      .getResourceAsStream("application.properties")
    if (stream == null) {
      throw new IllegalArgumentException("application.properties not found")
    }
    properties.load(stream)
    properties
  }
}
