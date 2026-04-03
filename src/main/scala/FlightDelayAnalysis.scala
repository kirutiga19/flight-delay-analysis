// import org.apache.spark.sql.SparkSession
// import org.apache.spark.sql.functions._
// import org.apache.spark.sql.types._

// object FlightDelayAnalysis {

//   case class DelayData(Airline: String, DelayReason: String, TotalDelay: Long)

//   def main(args: Array[String]): Unit = {
//     // 1. Initialize Spark Session
//     val spark = SparkSession.builder
//       .appName("FlightDelayAnalysis")
//       .master("local[*]") // Use all available local cores
//       .getOrCreate()

//     // For implicit conversions like converting RDDs to DataFrames
//     import spark.implicits._

//     // Set log level to WARN to reduce console noise
//     spark.sparkContext.setLogLevel("WARN")

//     println("========== Starting Flight Delay Analysis ==========")

//     // 2. Load the CSV data
//     val flightsDF = spark.read
//       .option("header", "true")
//       .option("inferSchema", "true")
//       .csv("data/flights_data.csv")

//     println("Raw Data Schema:")
//     flightsDF.printSchema()

//     // 3. Data Transformation and Cleaning
//     // Convert time strings to timestamps
//     val cleanedDF = flightsDF
//       .withColumn("ScheduledDepTS", to_timestamp(col("ScheduledDeparture"), "HH:mm"))
//       .withColumn("ActualDepTS", to_timestamp(col("ActualDeparture"), "HH:mm"))
//       .withColumn("ScheduledArrTS", to_timestamp(col("ScheduledArrival"), "HH:mm"))
//       .withColumn("ActualArrTS", to_timestamp(col("ActualArrival"), "HH:mm"))
//       // Handle null or empty delay reasons
//       .withColumn("DelayReason", 
//         when(col("DelayReason").isNull || col("DelayReason") === "", "Unknown")
//         .otherwise(col("DelayReason"))
//       )

//     // Calculate delay in minutes
//     val delaysDF = cleanedDF
//       .withColumn("DepartureDelayMinutes", 
//         (unix_timestamp(col("ActualDepTS")) - unix_timestamp(col("ScheduledDepTS"))) / 60
//       )
//       .withColumn("ArrivalDelayMinutes", 
//         (unix_timestamp(col("ActualArrTS")) - unix_timestamp(col("ScheduledArrTS"))) / 60
//       )
//       .select("Airline", "DelayReason", "DepartureDelayMinutes", "ArrivalDelayMinutes")

//     // 4. Aggregation
//     // Group by Airline and DelayReason, then sum the delays
//     val aggregatedDF = delaysDF
//       .groupBy("Airline", "DelayReason")
//       .agg(
//         sum("DepartureDelayMinutes").alias("TotalDepartureDelay"),
//         sum("ArrivalDelayMinutes").alias("TotalArrivalDelay")
//       )
//       .withColumn("TotalDelay", col("TotalDepartureDelay") + col("TotalArrivalDelay"))
//       .filter(col("TotalDelay") > 0) // We only care about actual delays
//       .orderBy("Airline", "DelayReason")

//     println("\n--- Aggregated Delay Data ---")
//     aggregatedDF.show()

//     // 5. Transform Data for Sunburst Visualization
//     // A Sunburst chart needs a hierarchical structure: labels, parents, values.
//     // We will create a structure like: Airline -> DelayReason -> TotalDelay

//     // First, get unique airlines to be the root of each hierarchy
//     val airlines = aggregatedDF.select("Airline").distinct().as[String].collect()

//     // Create rows for the root nodes (airlines)
//     val airlineRoots = airlines.map(airline => (airline, "", 0L)).toSeq.toDF("labels", "parents", "values")

//     // Create rows for the child nodes (delay reasons)
//     val reasonNodes = aggregatedDF.select(
//         col("DelayReason").as("labels"),
//         col("Airline").as("parents"),
//         col("TotalDelay").as("values")
//     )

//     // Union the roots and children
//     val sunburstDF = airlineRoots.union(reasonNodes)

//     println("\n--- Data Formatted for Sunburst Visualization ---")
//     sunburstDF.show()

//     // 6. Convert the final DataFrame to JSON and print to console
//     val sunburstJSON = sunburstDF.toJSON.collect().mkString("[", ",", "]")

//     println("\n========== JSON OUTPUT FOR VISUALIZATION ==========")
//     println(sunburstJSON)
//     println("====================================================")

//     // Stop the Spark session
//     spark.stop()
//   }
// }

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object FlightDelayAnalysis {

  def main(args: Array[String]): Unit = {
    // 1. Initialize Spark Session
    val spark = SparkSession.builder
      .appName("FlightDelayAnalysis")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    println("========== Starting Flight Delay Analysis (Reason as Parent) ==========")

    // 2. Load the CSV data
    val flightsDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("data/flights_data.csv")

    // 3. Data Transformation and Cleaning (same as before)
    val cleanedDF = flightsDF
      .withColumn("ScheduledDepTS", to_timestamp(col("ScheduledDeparture"), "HH:mm"))
      .withColumn("ActualDepTS", to_timestamp(col("ActualDeparture"), "HH:mm"))
      .withColumn("ScheduledArrTS", to_timestamp(col("ScheduledArrival"), "HH:mm"))
      .withColumn("ActualArrTS", to_timestamp(col("ActualArrival"), "HH:mm"))
      .withColumn("DelayReason", 
        when(col("DelayReason").isNull || col("DelayReason") === "", "Unknown")
        .otherwise(col("DelayReason"))
      )

    val delaysDF = cleanedDF
      .withColumn("DepartureDelayMinutes", (unix_timestamp(col("ActualDepTS")) - unix_timestamp(col("ScheduledDepTS"))) / 60)
      .withColumn("ArrivalDelayMinutes", (unix_timestamp(col("ActualArrTS")) - unix_timestamp(col("ScheduledArrTS"))) / 60)
      .select("Airline", "DelayReason", "DepartureDelayMinutes", "ArrivalDelayMinutes")

    // 4. Aggregation (same as before)
    val aggregatedDF = delaysDF
      .groupBy("Airline", "DelayReason")
      .agg(
        sum("DepartureDelayMinutes").alias("TotalDepartureDelay"),
        sum("ArrivalDelayMinutes").alias("TotalArrivalDelay")
      )
      .withColumn("TotalDelay", col("TotalDepartureDelay") + col("TotalArrivalDelay"))
      .filter(col("TotalDelay") > 0)
      .orderBy("DelayReason", "Airline")

    println("\n--- Aggregated Delay Data ---")
    aggregatedDF.show()

    // 5. *** NEW: Transform Data for the new Hierarchy (Reason -> Airline) ***
    
    // Create a broader category for delay reasons to simplify the chart
    val categorizedDF = aggregatedDF.withColumn("BroadReason",
      when(col("DelayReason") === "Technical Issue", "Technical Issue")
      .when(col("DelayReason") === "Weather", "Weather")
      .otherwise("Others") // Groups ATC, Late Arrival, Operational Reasons, etc.
    )

    // Create rows for the root nodes (our new broad categories)
    val reasonRoots = Seq(("Technical Issue", "", 0L), ("Weather", "", 0L), ("Others", "", 0L)).toDF("labels", "parents", "values")

    // Create rows for the child nodes (airlines under each reason)
    val airlineNodes = categorizedDF.select(
        col("Airline").as("labels"),
        col("BroadReason").as("parents"),
        col("TotalDelay").as("values")
    )

    // Union the roots and children to create the final structure
    val sunburstDF = reasonRoots.union(airlineNodes)

    println("\n--- Data Formatted for Sunburst Visualization (New Hierarchy) ---")
    sunburstDF.show()

    // 6. Convert the final DataFrame to JSON and print to console
    val sunburstJSON = sunburstDF.toJSON.collect().mkString("[", ",", "]")

    println("\n========== JSON OUTPUT FOR VISUALIZATION ==========")
    println(sunburstJSON)
    println("====================================================")

    spark.stop()
  }
}