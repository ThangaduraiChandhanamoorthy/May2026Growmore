# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "9df66148-a2ec-40c3-a43e-a8f6b135d283",
# META       "default_lakehouse_name": "Bronze_Layer",
# META       "default_lakehouse_workspace_id": "e86ee210-25e1-4958-a923-444c15ba95ad",
# META       "known_lakehouses": [
# META         {
# META           "id": "9df66148-a2ec-40c3-a43e-a8f6b135d283"
# META         },
# META         {
# META           "id": "ca6da44a-a71c-46e0-9a86-74632a05b3e6"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# This is my First Fabric Note Book

# CELL ********************

# MAGIC %%sql
# MAGIC show tables

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC df=spark.sql("select * from Bronze_Layer.dimemsion_city")
# MAGIC 


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

Df=spark.sql("select citykey,City from dimension_city")
display (Df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%fs ls abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/sample_datasets/nyc_taxi_green_2020_11.parquet

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.help()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.ls("Tables/")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.exists("abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/image")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.rm("abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/images/taxi_zone_map_bronx.jpg")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.rm("Files/images/",True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.cp("abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/Sample_datasets",
"abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/Sample_datasets_Test"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("csv").option("header","true").load("Files/April 2016.csv")
# df now is a Spark DataFrame containing CSV data from "Files/April 2016.csv".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%fs ls "Files/"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************




df=spark.sql("SELECT * FROM Bronze_Layer.dimension_customer LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.table("dimension_city")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_csv=spark.read.csv("Files/July 2016.csv",header=True,inferSchema=True)
display(df_csv)
##df_csv.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************


# MARKDOWN ********************


# MARKDOWN ********************

# ####How to dispaly metadata from datafram
#  *df.column-it will dispaly/get column 
#  *df.dtyape-it

# MARKDOWN ********************

# ####How to dispaly metadata from datafram
# *df.column-it will dispaly/get column
# *df.dtyape-it

# MARKDOWN ********************


# MARKDOWN ********************

# #### How to dispalay
# *

# CELL ********************

df.columns

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.dtypes

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.schema

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.printSchema

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df1=spark.createDataFrame([],"b string")
df1.isEmpty()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.put("Files/emp.csv","""Invoice	Invoice Date	Customer Name	Shipping Address	Product Name	Quantity	Amount
104	02-Jan-17	GORAKH S.	Irinjalakuda, Kochi, Kerala	Cycle	4	316104
105	04-Jan-17	RIZWANA S.	Anand, Vadodara, Gujarat	Auto	3	213369
142	05-Jan-17	BENIWAL R.	Faizabad, Lucknow  HQ, Uttar Pradesh	Auto	1	71123
163	15-Jan-17	VAISHALI N.	Berhampur, Berhampur, Odisha	Sports Bike	1	91206
186	20-Jan-17	NITIN B.	Shrirampur, Pune, Maharashtra	Motor Bike	3	241053
188	02-Feb-17	DASHRATH S.	Tehri, Dehradun, Uttarakhand	Cycle	1	79026
219	24-Feb-17	SANJAY D.	Mahesana, Ahmedabad HQ, Gujarat	Bike	5	468330
237	27-Feb-17	HARISHCHANDRA K.	Tonk, Ajmer, Rajasthan	Sports Bike	1	91206
264	14-Mar-17	BHARAT S.	Khandwa, Indore, Madhya Pradesh	Sports Bike	1	91206
330	17-Mar-17	TANAJI V.	Anakapalle, Visakhapatnam, Andhra Pradesh	Motor Bike	5	401755
331	08-Apr-17	SUPRIYA S.	Shahjahanpur, Bareilly, Uttar Pradesh	Auto	1	71123
333	14-Apr-17	VIDYA K.	Madhubani, Muzaffarpur, Bihar	Electric Bike	3	301296
333	14-Apr-17	VIDYA K.	Madhubani, Muzaffarpur, Bihar	Electric Bike	3	301296
352	16-Apr-17	NARENDRA P.	Sitamarhi, Muzaffarpur, Bihar	Electric Bike	4	401728
378	18-Apr-17	NARESH D.	Gokak, North Karnataka, Karnataka	Bike	4	374664
387	24-Apr-17	RAVIKUMAR S.	Cachar, Guwahati HQ, Assam	Sports Bike	1	91206
						
						
387	24-Apr-17	RAVIKUMAR S.	`	Sports Bike	1	91206
449	02-May-17	YASHWANT P.	Chamoli, Dehradun, Uttarakhand	#N/A	3	280998
609	15-May-17	MARY T.	Hardoi, Bareilly, Uttar Pradesh	Electric Bike	4	401728
622	25-May-17	PANDURANG H.	Tuticorin, Madurai, Tamilnadu	Bike	5	468330
640	16-Jun-17	VANITA V.	West Champaran, Muzaffarpur, Bihar	Sports Bike	1	91206
640	16-Jun-17	VANITA V.	West Champaran, Muzaffarpur, Bihar	#N/A	1	91206
669	25-Jun-17	SANJAY K.	Faizabad, Lucknow  HQ, Uttar Pradesh	Motor Bike	3	241053
689	29-Jun-17	VAISHALI S.	Satara, Pune, Maharashtra	Motor Bike	1	80351
690	08-Jul-17	UMESH T.	South Presidency, Calcutta, West Bengal	Auto	4	284492
706	12-Jul-17	KARUNESH D.	Ahmednagar, Pune, Maharashtra	Auto	5	355615
706	12-Jul-17	KARUNESH D.	Ahmednagar, Pune, Maharashtra	Auto	5	355615
709	21-Jul-17	PADMA P.	Osmanabad, Aurangabad, Maharashtra	Cycle	2	158052
721	13-Aug-17	SUKDEO B.	Sikar, Jodhpur, Rajasthan	Cycle	3	237078
733	19-Aug-17	MADHAV L.	Krishnagiri, Coimbatore, Tamilnadu	Bike	1	93666
762	23-Aug-17	KIRAN J.	Bhojpur, Patna HQ, Bihar	Motor Bike	1	80351
787	31-Aug-17	JANARDAN A.	Tehri, Dehradun, Uttarakhand	Electric Bike	2	200864
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.head("abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/employees.csv")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read.csv("Files/employees.csv",header=True,inferSchema=True,nullValue="null")
#display(df)
#df.show()
col=df.columns
print("Hi Total number of column : {len(col)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

col=df.columns
print(f"Hi Total number of column : { len(col) }")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

col=df.columns
print(f"Hi Total number of column :{len(col)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.sql("select * from green_tripdata_2017")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import *  #StructType, StructField,StringType,IntegerType 

emp_schema=StructType([StructField('TransDate',StringType(),True),
StructField('Account',IntegerType(),True),
StructField('Customer', StringType(),True),
StructField('Department',IntegerType(),True),
StructField('Amount',IntegerType(),True)])


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_csv=spark.read.csv("Files/April 2016.csv",header=True,schema=emp_schema,nullValue="null")
display(df_csv)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import *
from pyspark.sql.functions import col
df4=df_csv.withColumn("TransDate",col("TransDate").cast(DateType()))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import *
from pyspark.sql.functions import col,to_date
df4=df_csv.withColumn("TransDate",to_date(col("TransDate"),"dd-MMM-yy"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df4)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

test=df_csv.columns
len(test)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_csv.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC select CURRENT_DATE(),CURRENT_TIMESTAMP()

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### How to dispay metadata from datafram
# *df.columns - it will dispaly/get columns
# *df.dtype - it will display /get column name with datatype
# *df.schema - it dispaly /get pasprk internal schema
# *df.printschema - it will print the schema

# CELL ********************

df_csv.columns

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_csv.dtypes

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_csv.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_csv.schema

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

Num=df_csv.columns
display(Num)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************


# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ####How to dispaly data from datafram
# *df.show()- datafram function
# *df.collect ()
# df.count()
# display (df) -- notebook function 

# CELL ********************

display(df_csv)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_csv.show(30)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_csv.count()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_csv.collect()[2]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df2=spark.createDataFrame([],"a string")
#df2.show()
df2.isEmpty()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_csv.isEmpty()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Hi this is my paython notebook")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

col_T=df_csv.columns
##display(cou)
print(f"Total table count:{len(col_T)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read.csv("Files/April 2016.csv",header=True,inferSchema=True,nullValue="null")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_csv=spark.read.csv("Files/July 2016.csv",header=True,inferSchema=True)
display(df_csv)
##df_csv.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("csv").option("header","true").load("Files/April 2016.csv")
# df now is a Spark DataFrame containing CSV data from "Files/April 2016.csv".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read.csv("Files/April 2016.csv",header=True,inferSchema=True,nullValue="null")
#display(df)
df.dtypes
#yyyy-mm-dd  ---dd-mm-yyyy

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#How to get pyspark schema from dataframe we can use df.schema
df.schema

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Pyspark -- library
#sql - module
#Type - class
#inside class it can have functions or /methods

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import * # StructType,StructField,String
from pyspark.sql.functions import *

April_csv=StructType(
    [StructField('Transdate',StringType(),True),
    StructField('Account',IntegerType(),True),
    StructField('Customer',StringType(),True),
    StructField('Department',IntegerType(),True),
    StructField('Amount',IntegerType(),True)]
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import *  #StructType, StructField,StringType,IntegerType 

emp_schema=StructType([StructField('TransDate',StringType(),True),
StructField('Account',IntegerType(),True),
StructField('Customer', StringType(),True),
StructField('Department',IntegerType(),True),
StructField('Amount',IntegerType(),True)])


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read.csv("Files/April 2016.csv",header=True,schema=April_csv,nullValue="null")
#display(df)
df.dtypes
#yyyy-mm-dd  ---dd-mm-yyyy

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Changing datatype

Type casting - changing data type

df.withcolumn is a transformation we can use for adding column or
 changing datatype /type casting

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df5=df.withColumn("Transdate",col("Transdate").cast(DateType()))
df5.dtypes

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import to_date,cast
df5=df.withColumn("Transdate",to_date(col("Transdate"),"dd-MMM-yy"))
#df5.dtypes
display(df5)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
