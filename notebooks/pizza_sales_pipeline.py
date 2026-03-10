
path = "/Workspace/Users/payalyadav8225@gmail.com/spark-pizza-sales-project/data/"
orders = spark.read.csv(path + "orders.csv", header=True, inferSchema=True)
order_details = spark.read.csv(path +"order_details.csv", header = True, inferSchema=True)
pizzas = spark.read.csv(path + "pizzas.csv", header = True, inferSchema=True)
pizza_type = spark.read.csv(path + "pizza_types.csv", header = True, inferSchema=True)

sales = order_details.join(pizzas, "pizza_id").join(pizza_type, "pizza_type_id").join(orders, "order_id")

from pyspark.sql.functions import col 
sales = sales.withColumn("revenue", col("quantity") * col("price"))
display(sales)

sales.write.mode("overwrite").saveAsTable("pizza_sales_clean")

sales.groupBy("name") \
.sum("revenue") \
.orderBy("sum(revenue)", ascending=False) \
.show()