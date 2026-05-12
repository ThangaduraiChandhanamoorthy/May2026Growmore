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

# MARKDOWN ********************

# #### Window function
# * There is 3 categories
# * Aggregate functions (Min,Max,sum,avg,count)
# * Ranking functions (Rank,dense_rank,percent_rank,row_number,ntile)
# * Value functions (lag,lead,first_row,last_row)

# CELL ********************

from pyspark.sql.functions import *

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read.format("excel").option("header","True").option("inferSchema","True").load("Files/EmpDept.xlsx")
#display(df)


df.write.mode("overwrite").saveAsTable("Emp_sales")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC select Empno,Deptno,sal,sum(SAL)over(partition by deptno order by sal desc) Running_Total,
# MAGIC 
# MAGIC avg(SAL)over(order by sal desc) Running_Avg
# MAGIC 
# MAGIC  from emp_sales

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC select Empno,Deptno,sal,
# MAGIC rank()OVER(PARTITION by deptno order by sal desc) as Rank_s,
# MAGIC dense_rank()OVER(order by sal desc) as Rank_D,
# MAGIC percent_rank()OVER(order by sal desc) as Rank_Per,
# MAGIC Row_number()OVER(order by sal desc) as Rownumber,
# MAGIC ntile(2)OVER(order by sal desc) as ntile_t
# MAGIC  from Emp_sales order by deptno asc

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.window import  *


df_w=(df.select("empno","Deptno","sal").withColumn("Rank_S",rank().over(Window.orderBy(col("sal").desc())))
.withColumn("Rank_D",dense_rank().over(Window.partitionBy(col("deptno")).orderBy(col("sal").desc())))
.withColumn("Rank_Per",percent_rank().over(Window.orderBy(col("sal").desc())))
.withColumn("Rownum",row_number().over(Window.orderBy(col("sal").desc())))
.withColumn("Ntile",ntile(3).over(Window.orderBy(col("sal").desc())))


)
display(df_w)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
