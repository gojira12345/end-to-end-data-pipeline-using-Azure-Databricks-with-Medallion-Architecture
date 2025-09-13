# Databricks notebook source
from pyspark.sql.session import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from delta.tables import DeltaTable


#initilaizing the app
spark=SparkSession.builder.appName("SilverLayer").getOrCreate()



# Set Spark configuration for authenticating to Azure Data Lake Storage Gen2 with OAuth
conf code 



jdbc_url = "jdbc:mysql://ecomdatabase.mysql.database.azure.com:3306/sales"
driver="com.mysql.cj.jdbc.Driver"
user = dbutils.secrets.get("mysql-credentials-scope", "sqlDbUserName")
passw = dbutils.secrets.get("mysql-credentials-scope", "sqlDbPassword")



version_state_table_path="dbfs:/user/hive/warehouse/version_state_management"
version_state_management_delta_table=DeltaTable.forPath(spark,version_state_table_path)
#setting the path of bronze layer
bronze_layer="abfss://sales@ecomstorageaccountgangul.dfs.core.windows.net/bronze"
#setting the path of silver layer
silver_layer="abfss://sales@ecomstorageaccountgangul.dfs.core.windows.net/silver"
#Orders and customers pecific silver path
silver_layer_orders_path='abfss://sales@ecomstorageaccountgangul.dfs.core.windows.net/silver/orders'
silver_layer_customers_path='abfss://sales@ecomstorageaccountgangul.dfs.core.windows.net/silver/customers'
silver_layer_orders_delta_table=DeltaTable.forPath(spark,silver_layer_orders_path)
silver_layer_customers_delta_table=DeltaTable.forPath(spark,silver_layer_customers_path)



#getting latest bronze version from bronze layer
def get_latest_bronze_version(spark,bronze_layer,table):
    
    latest_version=spark.sql(f"DESCRIBE HISTORY '{bronze_layer}/{table}'").select(max(col('version'))).collect()[0][0]
    print(f"latest version of bronze {table}  is {latest_version}")
    return latest_version


bronze_latest_version_orders=get_latest_bronze_version(spark,bronze_layer,"orders")
bronze_latest_version_customers=get_latest_bronze_version(spark,bronze_layer,"customers")


#creating a function to Fetch bronze last processed version by silver form version_state_management table for order and customers

def get_last_processed_bronze_version_by_silver(spark,table):
    table_name=f'bronze_{table}'
    last_processed_version_by_silver=spark.sql(f"SELECT last_processed_version FROM version_state_management WHERE name = '{table_name}'").collect()[0][0]
    print(f"last processed version of bronze {table} by silver is {last_processed_version_by_silver}")
    return last_processed_version_by_silver


bronze_orders_last_processed_version_by_silver=get_last_processed_bronze_version_by_silver(spark,'orders')
bronze_customers_last_processed_version_by_silver=get_last_processed_bronze_version_by_silver(spark,'customers')



def order_qualtiy_check(spark,silver_layer,df_orders):
    #checking for null values in primary key
    invalid_pk_orders_df=df_orders.filter(col("order_id").isNull())
    
    # checking for logical error created_at>last_updated_at
    invalid_created_at_orders_df=df_orders.filter(col("created_at")>col("last_updated_at"))
    #checking for invalid price 
    invalid_price_ranges_df=df_orders.filter((col('price')<0) | (col('price')>10000))

    # Log and quarantine the bad records
    if invalid_pk_orders_df.count()>0:
         print("{invalid_pk_orders_df.count()} invalid records found in orders table}")
         invalid_pk_orders_df.write.format("parqet").mode("append").save(f"{silver_layer}/orders_quarantine_records/invalid_pk_orders")
    elif invalid_created_at_orders_df.count()>0:
         print("{invalid_created_at_orders_df.count()} invalid records found in orders table}")
         invalid_created_at_orders_df.write.format("parquet").mode("append").save(f"{silver_layer}/orders_quarantine_records/invalid_created_at")
    elif invalid_price_ranges_df.count()>0:
         print("{invalid_price_ranges_df.count()} invalid records found in orders table}")
         invalid_price_ranges_df.write.format("parquet").mode("append").save(f"{silver_layer}/orders_quarantine_records/invalid_price_ranges")

    else:
        print("No invalid records found in orders table")    



def customers_quality_check(spark,silver_layer,df_customers):
    #checking for null values in primary key customers
    invalid_pk_customers_df=df_customers.filter(col("customer_id").isNull())  
    #invalid creation logic 
    invalid_created_at_customers_df=df_customers.filter(col("created_at")>col("last_updated_at"))
    # 3. Check for invalid email format
    email_regex = r"^\S+@\S+\.\S+$"
    invalid_email_customers_df = df_customers.filter(~col("customer_email").rlike(email_regex))  

    # Log and quarantine the bad records
    if invalid_pk_customers_df.count()>0:
         print("{invalid_pk_customers_df.count()} invalid records found in customers table}")
         invalid_pk_customers_df.write.format("parquet").mode("append").save(f"{silver_layer}/customers_quarantine_records/invalid_pk_customers")
    elif invalid_created_at_customers_df.count()>0:
         print("{invalid_created_at_customers_df.count()} invalid records found in customers table}")
         invalid_created_at_customers_df.write.format("parquet").mode("append").save(f"{silver_layer}/customers_quarantine_records/invalid_created_at")
    elif invalid_email_customers_df.count()>0:
         print("{invalid_email_customers_df.count()} invalid records found in customers table}")
         invalid_email_customers_df.write.format("parquet").mode("append").save(f"{silver_layer}/customers_quarantine_records/invalid_email_customers")
    else:
        print("No invalid records found in customers table")     

  

#now latest version of bronze will be compared with the last bronze version that was processed by silver 
def orders_process(spark,df_orders):

    

    #doing cleaning,standardization and transformations on orders
    df_orders=df_orders.withColumn("order_id",col('order_id').cast(IntegerType()))\
         .withColumn("customer_id",col("customer_id").cast(IntegerType()))\
         .withColumn("product_id",col("product_id").cast(IntegerType()))\
         .withColumn("created_at",col("created_at").cast(TimestampType()))\
         .withColumn("dispatch_date",col("dispatch_date").cast(TimestampType()))\
         .withColumn("expected_delivery_date",col("expected_delivery_date").cast(TimestampType()))\
         .withColumn("total_qty_ordered",col("total_qty_ordered").cast(IntegerType()))\
         .withColumn("price",col("price").cast(DecimalType(10,2)))\
         .withColumn("status",col("status").cast(StringType()))\
         .withColumn("last_updated_at",col("last_updated_at").cast(TimestampType()))

    #clean df
    df_orders_cleaned=df_orders.filter(col("order_id").isNotNull())\
         .filter(col("created_at")<=col("last_updated_at"))\
         .filter((col('price')>=0) & (col('price')<=10000))     

    #transformations
    df_orders_cleaned=df_orders_cleaned.withColumn("created_at_month_year",date_format(col('created_at'),"yyyy-MM"))\
         .withColumn("dispatch_date_month_year",date_format(col("dispatch_date"),"yyyy-MM"))\
         .withColumn("expected_delivery_date_month_year",date_format(col("expected_delivery_date"),"yyyy-MM"))\
         .withColumn("order_amount",col("total_qty_ordered")*col("price"))

    return df_orders_cleaned   
     
    


def customers_process(spark,df_customers):
    #casting
    df_customers=df_customers.withColumn("customer_id",col("customer_id").cast(IntegerType()))\
            .withColumn("created_at",col("created_at").cast(TimestampType()))\
            .withColumn("customer_name",col("customer_name").cast(StringType()))\
            .withColumn("customer_email",col("customer_email").cast(StringType()))\
            .withColumn("tier",col("tier").cast(StringType()))\
            .withColumn("state",col("state").cast(StringType()))\
            .withColumn ("last_updated_at",col("last_updated_at").cast(TimestampType()))
    #cleaned
    df_customers_cleaned=df_customers.filter(col("customer_id").isNotNull())\
                                 .filter(col("created_at")<=col("last_updated_at"))    
                                 
    #transformations
    df_customers_cleaned=df_customers_cleaned.withColumn("created_at_month_year",date_format(col("created_at"),"yyyy-MM"))\
               .withColumn("customer_name",trim(upper(col("customer_name"))))\
               .withColumn("customer_email",trim(col("customer_email")))\
               .withColumn("tier",trim(initcap(col("tier"))))\
               .withColumn("customer_type",expr("CASE WHEN tier IN ('Gold') THEN 'Premium' WHEN tier IN ('Silver') THEN 'Standard' ELSE 'Basic' END")) \
               .withColumn("state",trim(upper(col("state"))))\
               .withColumn("last_updated_at_month_year",date_format(col("last_updated_at"),"yyyy-MM"))                                
   
    return df_customers_cleaned



#now need to create function to update the version state management table
def update_version_state_table(spark,version_state_management_delta_table,bronze_latest_version_orders,bronze_latest_version_customers):
    
    updated_version_state_data=[("bronze_orders",bronze_latest_version_orders),("bronze_customers",bronze_latest_version_customers)]
    updated_version_state_df=spark.createDataFrame(updated_version_state_data,["name","last_processed_version"])
    (version_state_management_delta_table.alias("target")
      .merge(updated_version_state_df.alias("source"),
           "target.name=source.name"
           )
      .whenMatchedUpdate(set={"last_processed_version":col("source.last_processed_version")})    
      .whenNotMatchedInsert(values={
       "name":col("source.name"),
       "last_processed_version":col("source.last_processed_version") 
      }      
      ).execute())



def orders_merge(silver_layer_orders_delta_table,df_orders_final):
    # Perform the merge operation
    silver_layer_orders_delta_table.alias("target") \
    .merge(
        df_orders_final.alias("source"),
        "target.order_id = source.order_id"
    ) \
    .whenMatchedUpdateAll() \
    .whenNotMatchedInsertAll() \
    .execute()


def customers_merge(silver_layer_customers_delta_table,df_customers_final):

        
                  
        silver_layer_customers_delta_table.alias("target") \
        .merge(
            df_customers_final.alias("source"),
            # This is the main join condition on the unique business key (customer_id)
            "target.customer_id = source.customer_id AND target.active = true AND " +
            # This part checks for changes in any of the tracked attributes
            "(" +
            "target.customer_email != source.customer_email OR " +
            "target.tier != source.tier OR " +
            "target.state != source.state OR " +
            "target.customer_type != source.customer_type" +
            ")"
        ) \
        .whenMatchedUpdate(set={
            # Set the end_date of the old record to the current timestamp
            "end_date": current_timestamp(),
            # Mark the old record as inactive
            "active": lit(False)
        }) \
        .execute()

        print("SCD Type 2 merge: Step 1 complete.")

        # ---------------------------------------------------------------------------------
        # STEP 2: Insert new records and the new versions of the updated records.
        # ---------------------------------------------------------------------------------

        print("Beginning SCD Type 2 merge: Step 2 (Inserting new records)")

        # This temporary view is necessary to insert new records and the new version of changed records.
        # It ensures we are only looking at the incoming data for insertion.
        df_customers_final.createOrReplaceTempView("df_customers_final_view")

        # The second merge statement handles inserts
        silver_layer_customers_delta_table.alias("target") \
        .merge(
            spark.table("df_customers_final_view").alias("source"),
            # The condition is set to a "dummy" check that will always return false for existing records
            # and true for new records. This is a common pattern to trigger the "whenNotMatched" clause.
            "target.customer_id = source.customer_id AND target.active = true"
        ) \
        .whenNotMatchedInsert(values={
            "customer_id": col("source.customer_id"),
            "created_at": col("source.created_at"),
            "customer_name": col("source.customer_name"),
            "customer_email": col("source.customer_email"),
            "tier": col("source.tier"),
            "state": col("source.state"),
            "last_updated_at": col("source.last_updated_at"),
            "created_at_month_year": col("source.created_at_month_year"),
            "customer_type": col("source.customer_type"),
            "last_updated_at_month_year": col("source.last_updated_at_month_year"),
            "start_date": current_timestamp(),  # Use the current timestamp for the new version
            "end_date": lit("9999-12-31"),
            "active": lit(True)
        }) \
        .execute()

        print("SCD Type 2 merge: Step 2 complete.")



def read_bronze_orders_incrementally(spark, bronze_layer_path, bronze_orders_last_processed_version_by_silver, bronze_latest_version_orders):
    
    """Reads incremental data from the bronze layer based on versioning."""
    if bronze_orders_last_processed_version_by_silver < bronze_latest_version_orders:
        
        print(f"New data found in bronze layer. Reading versions from {bronze_orders_last_processed_version_by_silver+1} to {bronze_latest_version_orders}.")
        df_orders = spark.read.format("delta") \
            .option("readChangeFeed", "true") \
            .option("startingVersion", bronze_orders_last_processed_version_by_silver+1) \
            .option("endingVersion", bronze_latest_version_orders) \
            .load(f"{bronze_layer}/orders")
        return df_orders
    else:
        print("No new  orders data found in bronze layer.")
        return None


def read_bronze_customers_incrementally(spark, bronze_layer_path, bronze_customers_last_processed_version_by_silver, bronze_latest_version_customers):
    
    """Reads incremental data from the bronze layer based on versioning."""
    if bronze_customers_last_processed_version_by_silver < bronze_latest_version_customers:
        
        print(f"New data found in bronze layer. Reading versions from {bronze_customers_last_processed_version_by_silver+1} to {bronze_latest_version_customers}.")
        df_orders = spark.read.format("delta") \
            .option("readChangeFeed", "true") \
            .option("startingVersion", bronze_customers_last_processed_version_by_silver+1) \
            .option("endingVersion", bronze_latest_version_customers) \
            .load(f"{bronze_layer}/customers")
        return df_orders
    else:
        print("No new  customers data found in bronze layer.")
        return None


if bronze_orders_last_processed_version_by_silver < bronze_latest_version_orders:
    df_orders=read_bronze_orders_incrementally(spark,bronze_layer,bronze_orders_last_processed_version_by_silver,bronze_latest_version_orders)
    order_qualtiy_check(spark,silver_layer,df_orders)
    df_orders_final=orders_process(spark,df_orders)
    
    #now run the merge operation
    orders_merge(silver_layer_orders_delta_table,df_orders_final)
    



#spark.read.format("delta").load(f"{silver_layer}/customers").show()


if bronze_customers_last_processed_version_by_silver < bronze_latest_version_customers:
    df_customers=read_bronze_customers_incrementally(spark,bronze_layer,bronze_customers_last_processed_version_by_silver,bronze_latest_version_customers)
    customers_quality_check(spark,silver_layer,df_customers)
    df_customers_final=customers_process(spark ,df_customers)
    #now run the merge operation
    customers_merge(silver_layer_customers_delta_table,df_customers_final)
    


if bronze_latest_version_orders > bronze_orders_last_processed_version_by_silver or \
   bronze_latest_version_customers > bronze_customers_last_processed_version_by_silver:
    
    print("New data was processed. Updating version state management table.")
    update_version_state_table(
        spark,
        version_state_management_delta_table,
        bronze_latest_version_orders,
        bronze_latest_version_customers
    )
else:
    print("No new data was processed. Version state management table remains unchanged.")




