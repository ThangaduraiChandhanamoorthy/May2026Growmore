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

# CELL ********************

df = spark.sql("SELECT * FROM Bronze_Layer.emp_salary LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import *
df_schema=StructType([StructField('TransDate', StringType(), True), StructField('Account', IntegerType(), True), StructField('Customer', StringType(), True), StructField('Department', IntegerType(), True), StructField('Amount', IntegerType(), True)])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read.csv("Files/April 2016.csv",header=True,schema=df_schema)
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("csv").option("header","true").load("Files/sample_datasets/us_population_county_area.csv")
# df now is a Spark DataFrame containing CSV data from "Files/sample_datasets/us_population_county_area.csv".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Metadata Transformation
# 
# * Adding column ---_df.withcolumn
# * Chanage the column data type ----df.withcoulmn
# * renaming column ---df.withcolumnRenamed
# * droping or removing column -- df.drop
# * Renaming all the column-- df.toDF()

# MARKDOWN ********************


# MARKDOWN ********************

# #### Data Transformation
# 
# * Removing null values --- df.dropna
# * Removing duplicate --- df.dopduplicate
# * Filtering data - df.filter or df.where()
# * selecting required columns - df.select()
# * selecting required column with SQL based expressions --df.select Exp()
# 


# MARKDOWN ********************

# * Converting or filling null values --- df.Fillna
# * grouping data ---- df.groupby
# * grouping functions or aggregate functions--- df.groupby().agg(min(),max(),avrg(),count(),sum())
# * sorting data - df.oredrby
# * Merging data frame -df.joins
# * Increasing or decreasing no partitions df.repartition()/df.coales()


# MARKDOWN ********************

# *

# CELL ********************

#Adding column

display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC select CURRENT_DATE,current_Timestamp

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import *

df1=(df.withColumn("Create_Date",current_date())
.withColumn("Created_by",lit("Lokesh"))
.withColumn("TransDate",to_date("TransDate","dd-MMM-yy"))
.drop("Department","customer")
.withColumnRenamed("Amount","Sales")
.select("TransDate","Account","Created_by")

)

display(df1)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df2=df1.toDF("SalesDate","AccountID")
display(df2)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Drop null values (drpopna())

df.dropna()
df.dropna(subset="TransDate")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Remove or dropduplicat()
df1=df.dropDuplicates("Customer")
display(df1)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#order by or Sorting
from pyspark.sql.functions import *

display(df.orderBy("Amount",ascending=True))

#help(df.orderBy)
#df.sort(df.Amount.desc()).show(10)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Replace Null : fillna() or na.fill

df.fillna({"Amount":0,"Transdate":"23-01-2026"})
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Core python

#Variable
#Collections -- List[],Tubeles(),sets{},dict{}
#loops --- For loop or while loop
#Functions




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************


# MARKDOWN ********************

# #### Narrow or wide transformation
# * no of task decided based on no of partitions. 1 partition = 1 task , 10 partition = 10 task
# * How nof partition will be decided?
# * Based on size of data 
# * if data is more that 128 MB then nof particition will be create 
# 
# * 1gp/128mB = 8 Partion /8 task
# * 10GP/128MB = 80 partition / 80 task
# * No of stage will be decided based on transformation type

# CELL ********************

#df.rdd.getNumPartitions()
df_new=df.repartition(4,"Department")
df_new.rdd.getNumPartitions()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import *

df_new1=df_new.withColumn("Partition",spark_partition_id())
#df_new1.rdd.getNumPartitions()
display(df_new1)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_new1.groupBy("Partition").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_new=df.repartition(10,"Department")
#df_new.rdd.getNumPartitions()

df_col=df_new.coalesce(3)
df_col.rdd.getNumPartitions()



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import *




df_new1=df_new.repartition(4,"Department")
df_new2=df_new1.withColumn("Partition",spark_partition_id())

display(df_new2)

#df_new1.rdd.getNumPartitions()
#display(df_new)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_new3=df_new2.groupBy("Partition").count()
#display(df_new3)
df_new3.rdd.getNumPartitions()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#new_Test=df.repartition(4)
#new_Test.rdd.getNumPartitions

#display(df)

test=df.repartition(4)

#test.rdd.getNumPartitions()


T=test.coalesce(2)
T.rdd.getNumPartitions()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#display(df)

df1=df.groupBy("Department").agg(min("Amount").alias("Min_Amount"),
max("Amount").alias("Max_Amount"),
avg("Amount").alias("Avg_Amount"),
sum("Amount").alias("Total_Amount"),



)

display(df1).count()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.createTempView("df_v")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC #Window function
# MAGIC 
# MAGIC #Rank()
# MAGIC #Dense_Rank()
# MAGIC #Percent_Rank()
# MAGIC #Row_number()
# MAGIC #ntile()
# MAGIC 
# MAGIC %%sql
# MAGIC select * from df_v
# MAGIC #df_window=spark.sql("""select * from )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


%%sql
select * from df_v


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=(spark.read.format("excel")
.option("header","True")
.option("inferSchema","True")
.load("Files/EmpDept.xlsx"))
df.write.mode("overwrite").saveAsTable("Emp_Salary")
#display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC select DEPTNO,sal,
# MAGIC rank()over(order by sal desc) as Rank,
# MAGIC dense_Rank()over(order by sal desc) as D_Rank,
# MAGIC lag(sal)over(order by sal desc) as lag_Lag,
# MAGIC lead(sal)over(order by sal desc) as lead_Lead,
# MAGIC first_value(sal)over(order by sal desc) as Firstvalue,
# MAGIC last_value(sal)over(order by sal desc ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) as lastvalue
# MAGIC from emp_salary

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.window import *
from pyspark.sql.functions import *
df_w=(df.withColumn("Rank",rank().over(Window.orderBy(col("sal").desc())))
.withColumn("Rank_D",dense_rank().over(Window.orderBy(col("sal").desc())))
.withColumn("Rank_N",ntile(2).over(Window.orderBy(col("sal").desc()))))
#df_w=df.withColumn("Test",lit("Hi"))
display(df_w)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

Window functions 

#Different types of window functions

Ranking --- Rank(),Dense_Rank,percent_rank(),row_number,ntile
Value functions -- Lag ,Lead ,First_row,Last_row

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC select empno,deptno,sal,
# MAGIC rank() OVER(PARTITION by deptno ORDER by sal desc) as Rank_T,
# MAGIC dense_Rank()over(order by sal desc) as D_Rank,
# MAGIC percent_rank()over(order by sal desc) as P_Rank,
# MAGIC row_number()over(order by sal desc) as Row_num,
# MAGIC ntile(2)over(order by sal desc) as ntile_T
# MAGIC from emp_salary

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.window import *
from pyspark.sql.functions import *

df_w=(df.select ("empno","deptno","sal").withColumn("Rank",rank().over(Window.orderBy(col("sal").desc())) )

.withColumn("Rank",rank().over(Window.orderBy(col("sal").desc())) )
.withColumn("D_Rank",dense_rank().over(Window.orderBy(col("sal").desc())) )
.withColumn("Per_Rank",percent_rank().over(Window.orderBy(col("sal").desc())) )
.withColumn("Rownumber",row_number().over(Window.orderBy(col("sal").desc())) )
.withColumn("ntile",ntile(2).over(Window.orderBy(col("sal").desc())) )
.withColumn("RunningTotal",sum("sal").over(Window.orderBy(col("sal").desc())) )
.withColumn("RunningAvg",avg("sal").over(Window.orderBy(col("sal").desc())) )
)

display(df_w)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Ranking functions
# * rank()over(Partion() orderby),dense_rank(),percent_rank(),row_num(),ntilt()
# * Group functions : min(),max(),sum(),count(),groupby(),avg()
# * value/analyticalfunctions : First_value(),last_value(),lead()-next row,lag()- previous row
# 
# 
# * Running Totla or cumulative sum we use value function 
# 
# 
# 


# CELL ********************

display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC select empno,deptno,sal,
# MAGIC sum(sal)OVER(order by sal,empno asc) Running_Total,
# MAGIC avg(sal)OVER(order by sal,empno asc) Running_Avg
# MAGIC 
# MAGIC  from emp_salary

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Joins
# 
# * inner join - only matching recorsd from both table
# * left join  -  all the recrod from left side table only matching records from right side
# * Right join - all the records from right side table and only matching record from left side table
# * fullouter join (it will give matchinga and non matching records from both table)
# * left anti join (non matching recorsds from left side table)
# * Right anti join (non matching recorsd from right siade table)
# * left semi join (matching records from left side table)
# * riht semi join (Matching records from right side table)

# CELL ********************

mssparkutils.fs.put("Files/Dep_csv.csv", """Depno,Depname,Location
10,Electornics,New york,
20,Furniture,Dallas,
30,Research,Chicago,
40,Operations,Boston""",True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read.csv("Files/Dep_csv.csv",header=True,inferSchema=True)
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("csv").option("header","true").option("inferSchema","True").load("Files/Dep.csv")
# df now is a Spark DataFrame containing CSV data from "Files/Dep.csv".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC select * 
# MAGIC from emp_sales
# MAGIC Right join emp_salary on emp_sales.deptno=emp_salary.deptno

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_emp = spark.sql("SELECT * FROM Bronze_Layer.emp_salary LIMIT 1000")
display(df_emp)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_dep = spark.sql("SELECT * FROM Bronze_Layer.emp_sales LIMIT 1000")
display(df_dep)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_join=df_dep.join(df_emp,df_dep["deptno"]==df_emp["deptno"],"inner")

df_Leftjoin=df_dep.join(df_emp,df_dep["deptno"]==df_emp["deptno"],"left")
df_Rightjoin=df_dep.join(df_emp,df_dep["deptno"]==df_emp["deptno"],"right")

display(df_Rightjoin)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



#df_fulljoin=df_dep.join(df_emp,df_dep["deptno"]==df_emp["deptno"],"full")

#df_leftantijoin=df_dep.join(df_emp,df_dep["deptno"]==df_emp["deptno"],"left_anti")

#df_Rightantijoin=df_dep.join(df_emp,df_dep["deptno"]==df_emp["deptno"],"right_anti")

df_leftsemijoin=df_dep.join(df_emp,df_dep["deptno"]==df_emp["deptno"],"left_semi")

#df_Rightsemijoin=df_dep.join(df_emp,df_dep["deptno"]==df_emp["deptno"],"right_semi")



display(df_leftsemijoin)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#select Expression

df_new=df_emp.selectExpr("EmpNo as Emplpyeenum","SAL as Empsalery","DEPTNO","current_Date as Createdate","SAL+NVL(COMM,0) as Commission")

display(df_new)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
