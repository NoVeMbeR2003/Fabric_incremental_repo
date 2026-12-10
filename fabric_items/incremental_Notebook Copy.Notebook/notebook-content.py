# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "60f3094e-fafd-455f-ba56-7a75c6c018cd",
# META       "default_lakehouse_name": "incremental_load_lakehouse",
# META       "default_lakehouse_workspace_id": "2e9c2321-17ff-43ea-9280-5697b5bc6b28",
# META       "known_lakehouses": [
# META         {
# META           "id": "60f3094e-fafd-455f-ba56-7a75c6c018cd"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************


from pyspark.sql import functions as F
from delta.tables import DeltaTable

# ==========================================
# 1. LOAD CONFIGURATION AND AUDIT TABLES
# ==========================================

config_df = spark.table("source_config")
audit_df = spark.table("audit_table")


# ==========================================
# 2. INCREMENTAL PROCESSING FUNCTION
# ==========================================

def process_file(source_file, date_column, target_table):

    print(f"Processing: {source_file}")

    # Read CSV from Lakehouse staging
    source_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"Files/staging/{source_file}")
    )

    # Convert date column into DateType
    source_df = source_df.withColumn(
        date_column,
        F.to_date(F.col(date_column), "yyyy-MM-dd")
    )

    # Get last processed date from audit table
    last_date = (
        spark.table("audit_table")
        .filter(F.col("SourceFile") == source_file)
        .select("LastProcessedDate")
        .first()[0]
    )

    # Identify new records
    if last_date is None:
        new_df = source_df
    else:
        new_df = source_df.filter(
            F.col(date_column) > F.lit(last_date)
        )

    # Count new records
    new_count = new_df.count()

    print(f"New records: {new_count}")

    # Insert new records and update audit table
    if new_count > 0:

        # Append records into target Delta table
        new_df.write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(target_table)

        # Find latest processed date
        latest_date = (
            new_df
            .select(F.max(F.col(date_column)))
            .first()[0]
        )

        # Update audit table
        audit_delta = DeltaTable.forName(
            spark, "audit_table"
        )

        audit_delta.update(
            condition=F.col("SourceFile") == source_file,
            set={
                "LastProcessedDate": F.lit(latest_date).cast("date")
            }
        )

        print(f"Audit updated: {latest_date}")

    else:
        print("No new records found.")

    print(f"Completed: {source_file}")


# ==========================================
# 3. PROCESS ALL CONFIGURED CSV FILES
# ==========================================

for row in config_df.collect():

    process_file(
        source_file=row["SourceFile"],
        date_column=row["DateColumn"],
        target_table=row["TargetTable"]
    )

print("Incremental processing completed!")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

customer_df = spark.table("customer")

print("Total rows:", customer_df.count())

display(
    customer_df.filter(
        col("CustomerID").between(2001, 2005)
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
