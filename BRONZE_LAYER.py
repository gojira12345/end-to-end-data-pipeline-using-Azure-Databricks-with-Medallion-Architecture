# Databricks notebook source
from pyspark.sql.session import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from delta.tables import DeltaTable

# COMMAND ----------

#Intializing the app
spark=SparkSession.builder.appName("BronzeLayer").getOrCreate()



Spark Conf Code Snippet


jdbc_url = "jdbc:mysql://ecomdatabase.mysql.database.azure.com:3306/sales"
driver="com.mysql.cj.jdbc.Driver"
user = dbutils.secrets.get("mysql-credentials-scope", "sqlDbUserName")
passw = dbutils.secrets.get("mysql-credentials-scope", "sqlDbPassword")




#setting the path of bronze layer
bronze_layer="abfss://sales@ecomstorageaccountgangul.dfs.core.windows.net/bronze"
#setting the path of timestamp state folder from where we will read the last updated timestamp
metadata_table_path = "abfss://sales@ecomstorageaccountgangul.dfs.core.windows.net/timestamp_state"



#referencing the timestate metadata delta table already present,this will be later used as the target table when we are doing merge operation
delta_table= DeltaTable.forPath(spark,metadata_table_path)



tables_to_process=['orders','customers']



#Defining a function to read the last updated timestamp df
def get_last_updated_timestamp(spark,metadata_table_path,table):
    last_time_stamp_df=spark.read.format("delta").load(metadata_table_path)
    if table=='orders':
          return last_time_stamp_df.filter(col("table_name")==table).select(col('last_updated_at'))
    elif table=='customers':
          return last_time_stamp_df.filter(col("table_name")==table).select(col('last_updated_at'))
    else:
        return None
    
   


#reading the last updated timestamp from the table for orders 
order_last_updated_at=get_last_updated_timestamp(spark,metadata_table_path,'orders')

#reading the last updated timestamp from the table for customers
customers_last_updated_at=get_last_updated_timestamp(spark,metadata_table_path,'customers')


order_last_updated_at.show()



customers_last_updated_at.show()



#creating the query string for orders and customers
orders_query=f"SELECT * from orders WHERE last_updated_at>'{order_last_updated_at.collect()[0][0]}'"
customers_query=f"SELECT * from customers WHERE last_updated_at>'{customers_last_updated_at.collect()[0][0]}'"



def customers_extract_and_load(spark,bronze_layer,customers_query,jdbc_url,driver,user,passw):
    df_customers=spark.read.format('jdbc')\
                      .option("url",jdbc_url)\
                      .option("driver",driver)\
                      .option("query",customers_query)\
                      .option("user",user)\
                      .option("password",passw)\
                      .load()
    
    if df_customers.count()>0:
        df_customers.write.mode("append").format("delta").option("delta.enableChangeDataFeed","true").save(f"{bronze_layer}/customers")
        print("new data added to customers table")
    else:
        print("No new data in customers table") 
                      

    return  df_customers                


def orders_extract_and_load(spark,bronze_layer,orders_query,jdbc_url,driver,user,passw):
    df_orders=spark.read.format('jdbc')\
                      .option("url",jdbc_url)\
                      .option("driver",driver)\
                      .option("query",orders_query)\
                      .option("user",user)\
                      .option("password",passw)\
                      .load()
    
    if df_orders.count()>0:
        df_orders.write.mode("append").format("delta").option("delta.enableChangeDataFeed","true").save(f"{bronze_layer}/orders")
        print("new data added to orders table")
    else:
        print("No new data in orders table") 
                      

    return  df_orders                



df_customers=customers_extract_and_load(spark,bronze_layer,customers_query,jdbc_url,driver,user,passw)
df_customers.show()



df_orders=orders_extract_and_load(spark,bronze_layer,orders_query,jdbc_url,driver,user,passw)
df_orders.show()



#defining a function to get the latest timestamp from the new records
def get_max_timestamp_df(df_customers,df_orders,customers_last_updated_at,order_last_updated_at):
    if df_orders.count()>0:
        new_order_last_updated_at=df_orders.select(max(col("last_updated_at"))).collect()[0][0]
        print("fetched the latest timestamp form new records in orders table")
    else :
        new_order_last_updated_at= order_last_updated_at.collect()[0][0]
        print("no new records in orders table hence keeping the timestamp as it is")


    if df_customers.count()>0:
       new_customer_last_updated_at=df_customers.select(max(col("last_updated_at"))).collect()[0][0]
       print("fetched the latest timestamp form new records in customers table")
    else:
       new_customer_last_updated_at=customers_last_updated_at.collect()[0][0]  
       print("no new records in customers table hence keeping the timestamp as it is")      



    if hasattr(new_order_last_updated_at,'strftime'):
        new_order_last_updated_at=new_order_last_updated_at.strftime('%Y-%m-%d %H:%M:%S')
    if hasattr(new_customer_last_updated_at,'strftime'):
        new_customer_last_updated_at=new_customer_last_updated_at.strftime('%Y-%m-%d %H:%M:%S')      


    new_timestamp_data=[("orders",new_order_last_updated_at),("customers",new_customer_last_updated_at)]
    
    new_timestamp_df=spark.createDataFrame(new_timestamp_data,["table_name","last_updated_at"])

    return new_timestamp_df
        


new_timestamp_df=get_max_timestamp_df(df_customers,df_orders,customers_last_updated_at,order_last_updated_at)
new_timestamp_df.show()



def update_time_stamp_state(spark,metadata_table_path,delta_table,new_timestamp_df):
    (delta_table.alias("target")
    .merge(new_timestamp_df.alias('source'),
           "target.table_name=source.table_name"
           )
    .whenMatchedUpdate(set={"last_updated_at":col("source.last_updated_at")})
    .whenNotMatchedInsert(values={
        "table_name":col("source.table_name"),
        "last_updated_at":col("source.last_updated_at")
    })
    .execute()
)   
    


update_time_stamp_state(spark,metadata_table_path,delta_table,new_timestamp_df)



spark.read.format("delta").load(metadata_table_path).display()
