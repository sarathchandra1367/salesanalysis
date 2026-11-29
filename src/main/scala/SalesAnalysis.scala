import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object SalesAnalysis {
  def main(args: Array[String]): Unit = {

    // Start Spark (local mode, 4 threads = mini cluster on your laptop)
    val spark = SparkSession.builder()
      .appName("SalesDataProcessing")
      .master("local[4]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    // TASK 1 + 2: Load the CSV dataset into a DataFrame
    println("\n=== TASK 2: Load CSV into DataFrame ===")
    val rawDF = spark.read
      .option("header", "true")      // first line has column names
      .option("inferSchema", "true") // Spark guesses column types
      .csv("data/sales_data.csv")
    println("Total records loaded: " + rawDF.count())

    // TASK 3a: Schema and structure
    println("\n=== 3a. Schema and structure ===")
    rawDF.printSchema()
    rawDF.show(5)
    println("Columns: " + rawDF.columns.mkString(", "))

    // TASK 3b: Missing or invalid values
    println("\n=== 3b. Missing / invalid values ===")
    println("Null (missing) count per column:")
    rawDF.select(rawDF.columns.map(c => sum(when(col(c).isNull, 1).otherwise(0)).alias(c)): _*).show()
    println("Invalid records (quantity <= 0 or unit price <= 0):")
    rawDF.filter(col("QuantitySold") <= 0 || col("UnitPrice") <= 0).show()

    // Clean data: drop rows with nulls and invalid numbers
    val cleanDF = rawDF.na.drop().filter(col("QuantitySold") > 0 && col("UnitPrice") > 0)
    println("Records after cleaning: " + cleanDF.count() + " (removed " + (rawDF.count() - cleanDF.count()) + ")")

    // TASK 3c: Total sales amount for each transaction
    println("\n=== 3c. Total sales per transaction ===")
    val salesDF = cleanDF.withColumn("TotalSales", col("QuantitySold") * col("UnitPrice"))
    salesDF.select("TransactionID", "ProductName", "QuantitySold", "UnitPrice", "TotalSales").show(10)

    // TASK 3d: Total revenue per category
    println("\n=== 3d. Revenue by category ===")
    salesDF.groupBy("Category")
      .agg(sum("TotalSales").alias("TotalRevenue"))
      .orderBy(desc("TotalRevenue"))
      .show()

    // TASK 3e: Top 5 best-selling products (by units sold)
    println("\n=== 3e. Top 5 best-selling products ===")
    salesDF.groupBy("ProductName")
      .agg(sum("QuantitySold").alias("UnitsSold"), sum("TotalSales").alias("Revenue"))
      .orderBy(desc("UnitsSold"))
      .limit(5)
      .show()

    // TASK 3f: Location-wise revenue
    println("\n=== 3f. Location-wise revenue ===")
    salesDF.groupBy("StoreLocation")
      .agg(sum("TotalSales").alias("TotalRevenue"))
      .orderBy(desc("TotalRevenue"))
      .show()

    // TASK 3g: Transactions above Rs. 10,000
    println("\n=== 3g. Transactions with total sales > 10000 ===")
    val bigSales = salesDF.filter(col("TotalSales") > 10000)
    println("Count: " + bigSales.count())
    bigSales.select("TransactionID", "ProductName", "StoreLocation", "TotalSales")
      .orderBy(desc("TotalSales")).show(10)

    // TASK 4: Grouping, aggregation, sorting, filtering together
    println("\n=== TASK 4a. Category x Location: count, total, average, max ===")
    salesDF.groupBy("Category", "StoreLocation")
      .agg(
        count("*").alias("Transactions"),
        sum("TotalSales").alias("TotalRevenue"),
        round(avg("TotalSales"), 2).alias("AvgSale"),
        max("TotalSales").alias("MaxSale"))
      .orderBy(desc("TotalRevenue"))
      .show(10)

    println("=== TASK 4b. Categories with average sale above 5000 (filter after aggregation) ===")
    salesDF.groupBy("Category")
      .agg(round(avg("TotalSales"), 2).alias("AvgSale"))
      .filter(col("AvgSale") > 5000)
      .orderBy(desc("AvgSale"))
      .show()

    println("=== TASK 4c. Monthly revenue ===")
    salesDF.withColumn("Month", date_format(to_date(col("TransactionDate")), "yyyy-MM"))
      .groupBy("Month")
      .agg(sum("TotalSales").alias("MonthlyRevenue"))
      .orderBy("Month")
      .show(12)

    // TASK 5: RDD vs DataFrame (same job: revenue per category)
    println("\n=== TASK 5. RDD vs DataFrame ===")
    println("A DataFrame row has a schema:  " + cleanDF.schema.fieldNames.mkString(", "))
    println("An RDD element is just a Row object: " + cleanDF.rdd.first())

    val t1 = System.nanoTime()
    val rddResult = cleanDF.rdd
      .map(r => (r.getAs[String]("Category"),
                 r.getAs[Number]("QuantitySold").doubleValue() * r.getAs[Number]("UnitPrice").doubleValue()))
      .reduceByKey(_ + _)
      .collect()
    val rddTime = (System.nanoTime() - t1) / 1e6

    val t2 = System.nanoTime()
    val dfResult = salesDF.groupBy("Category").agg(sum("TotalSales").alias("TotalRevenue")).collect()
    val dfTime = (System.nanoTime() - t2) / 1e6

    println("RDD result (manual map + reduceByKey):")
    rddResult.sortBy(-_._2).foreach { case (c, v) => println(f"  $c%-12s $v%.0f") }
    println("DataFrame result (groupBy + agg):")
    dfResult.sortBy(-_.getAs[Number]("TotalRevenue").doubleValue()).foreach(r => println(f"  ${r.getString(0)}%-12s ${r.getAs[Number](1).doubleValue()}%.0f"))
    println(f"RDD time: $rddTime%.1f ms | DataFrame time: $dfTime%.1f ms (tiny data, so timings are only indicative)")

    // TASK 6 + 7: Lazy evaluation, execution plan, optimization
    println("\n=== TASK 7. Lazy evaluation ===")
    println("Defining transformations (filter -> select -> withColumn -> filter)...")
    val query = cleanDF
      .filter(col("StoreLocation") === "Delhi")
      .select("ProductName", "QuantitySold", "UnitPrice")
      .withColumn("Total", col("QuantitySold") * col("UnitPrice"))
      .filter(col("Total") > 10000)
    println("Transformations defined. NO Spark job has run yet (check the Spark UI Jobs tab: nothing new).")

    println("\n=== TASK 6. Execution plan (Catalyst optimizer) ===")
    println("explain() only shows the plan; it still does not run the job.")
    query.explain(true) // parsed -> analyzed -> optimized logical plan -> physical plan

    println("Now calling an ACTION (show) - this triggers the real job:")
    query.show()

    println("\nOpen http://localhost:4040 in your browser:")
    println("  Jobs tab -> click a job -> DAG Visualization")
    println("  SQL / DataFrame tab -> click a query -> see the plan")
    println("Take your screenshots, then press ENTER here to finish.")
    scala.io.StdIn.readLine()
    spark.stop()
  }
}
