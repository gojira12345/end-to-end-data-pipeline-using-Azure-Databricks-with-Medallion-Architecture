# Databricks notebook source
from pyspark.sql.session import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from delta.tables import DeltaTable



#initilaizing the app
spark=SparkSession.builder.appName("GoldLayer").getOrCreate()


# Set Spark configuration for authenticating to Azure Data Lake Storage Gen2 with OAuth
conf code

#setting the path of silver layer
silver_layer="abfss://sales@ecomstorageaccountgangul.dfs.core.windows.net/silver"
#Orders and customers pecific silver path
silver_layer_orders_path='abfss://sales@ecomstorageaccountgangul.dfs.core.windows.net/silver/orders'
silver_layer_customers_path='abfss://sales@ecomstorageaccountgangul.dfs.core.windows.net/silver/customers'
#setting the path of gold layer
gold_layer="abfss://sales@ecomstorageaccountgangul.dfs.core.windows.net/gold"



def customer_aggregates_table(spark,silver_layer_orders_path,silver_layer_customers_path):
    df_orders=spark.read.format('delta').load(silver_layer_orders_path)
    df_customers=spark.read.format('delta').load(silver_layer_customers_path)
    
    df_orders_agg=df_orders.groupBy("customer_id").agg(sum(col("order_amount")).alias("lifetime_value"),countDistinct(col("order_id")).alias("total_orders"),
                                     countDistinct(expr("CASE WHEN order_type IN ('normal') THEN order_id ELSE NULL end ")).alias("normal_orders"),
                                     countDistinct(expr("CASE WHEN order_type IN ('subscription') THEN order_id ELSE NULL end ")).alias("subscription_orders"))

    #Aggregate sum of orders and ltv for each customer ,for the active customers

    df_customer_level_revenue_n_orders=df_customers.filter(col("active")==True).alias("c").join(
        df_orders_agg.alias("o"),
        on=col("c.customer_id") == col("o.customer_id"),
        how="left_outer"
    ).select(
        col("c.customer_id"),
        col("c.created_at"),
        col("c.customer_name"),
        col("c.customer_email"),
        col("c.tier"),
        col("c.customer_type"),
        col("c.state"),
        col("o.lifetime_value"),
        col("o.total_orders"),
        col("o.normal_orders"),
        col("o.subscription_orders") )
    #filling na with 0
    df_customer_level_revenue_n_orders=df_customer_level_revenue_n_orders.fillna({"lifetime_value":0,"total_orders":0,"normal_orders":0,"subscription_orders":0})
    
    return df_customer_level_revenue_n_orders



df_final=customer_aggregates_table(spark,silver_layer_orders_path,silver_layer_customers_path)

df_final.write.format("delta").mode("overwrite").save(gold_layer+"/customer_level_aggregates_table")

df_orders=spark.read.format('delta').load(silver_layer_orders_path)
df_customers=spark.read.format('delta').load(silver_layer_customers_path)



df_orders_agg=df_orders.groupBy("customer_id").agg(sum(col("order_amount")).alias("lifetime_value"),countDistinct(col("order_id")).alias("total_orders"),
                                     countDistinct(expr("CASE WHEN order_type IN ('normal') THEN order_id ELSE NULL end ")).alias("normal_orders"),
                                     countDistinct(expr("CASE WHEN order_type IN ('subscription') THEN order_id ELSE NULL end ")).alias("subscription_orders")
                                     )


#Aggregate sum of orders and ltv for each customer ,will first perform thr join with date range condition 

df_customer_level_revenue_n_orders=df_customers.filter(col("active")==True).alias("c").join(
    df_orders_agg.alias("o"),
    on=col("c.customer_id") == col("o.customer_id"),
    how="left_outer"
).select(
    col("c.customer_id"),
    col("c.created_at"),
    col("c.customer_name"),
    col("c.customer_email"),
    col("c.tier"),
    col("c.customer_type"),
    col("c.state"),
    col("o.lifetime_value"),
    col("o.total_orders"),
    col("o.normal_orders"),
    col("o.subscription_orders")
)

#filling na with 0
df_customer_level_revenue_n_orders=df_customer_level_revenue_n_orders.fillna({"lifetime_value":0,"total_orders":0,"normal_orders":0,"subscription_orders":0})


df_customer_level_revenue_n_orders=df_customer_level_revenue_n_orders.fillna({"lifetime_value":0,"total_orders":0,"normal_orders":0,"subscription_orders":0})


df_customer_level_revenue_n_orders.show()




