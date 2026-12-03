
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, when, lit, expr,
    row_number, monotonically_increasing_id
)
from pyspark.sql.window import Window


# =====================================================
# 1. SPARK SESSION
# =====================================================

spark = SparkSession.builder \
    .appName("ShopSmart_Ecommerce_ETL") \
    .getOrCreate()

spark.conf.set("spark.sql.ansi.enabled", "false")


# =====================================================
# 2. S3 PATHS
# =====================================================

bucket = "shopsmart-ecommerce-data-2026"

base_path = f"s3://{bucket}/Bronze_layer/"
silver_path = f"s3://{bucket}/silver/"
rejected_path = f"s3://{bucket}/rejected/"


# =====================================================
# 3. READ BRONZE CSV FILES
#    inferSchema=False prevents automatic type parsing
# =====================================================

customers = spark.read \
    .option("header", True) \
    .option("inferSchema", False) \
    .csv(base_path + "customers.csv")

orders = spark.read \
    .option("header", True) \
    .option("inferSchema", False) \
    .csv(base_path + "orders.csv")

products = spark.read \
    .option("header", True) \
    .option("inferSchema", False) \
    .csv(base_path + "products.csv")

items = spark.read \
    .option("header", True) \
    .option("inferSchema", False) \
    .csv(base_path + "order_items.csv")

payments = spark.read \
    .option("header", True) \
    .option("inferSchema", False) \
    .csv(base_path + "payments.csv")


# =====================================================
# 4. CLEAN BLANK STRINGS
# =====================================================

def clean_blanks(df):
    for column_name, data_type in df.dtypes:
        if data_type == "string":
            df = df.withColumn(
                column_name,
                when(
                    trim(col(column_name)) == "",
                    lit(None)
                ).otherwise(trim(col(column_name)))
            )
    return df


customers = clean_blanks(customers)
orders = clean_blanks(orders)
products = clean_blanks(products)
items = clean_blanks(items)
payments = clean_blanks(payments)


# =====================================================
# 5. REUSABLE VALIDATION FUNCTIONS
# =====================================================

def reject_missing(df, key, reason):
    invalid = df.filter(
        col(key).isNull()
    ).withColumn(
        "reject_reason", lit(reason)
    )

    valid = df.filter(
        col(key).isNotNull()
    )

    return valid, invalid


def reject_duplicates(df, key, reason):
    window_spec = Window.partitionBy(key).orderBy(
        monotonically_increasing_id()
    )

    temp = df.withColumn(
        "_row_number",
        row_number().over(window_spec)
    )

    invalid = temp.filter(
        col("_row_number") > 1
    ).drop("_row_number").withColumn(
        "reject_reason", lit(reason)
    )

    valid = temp.filter(
        col("_row_number") == 1
    ).drop("_row_number")

    return valid, invalid


def reject_invalid_number(df, column_name, reason):
    df = df.withColumn(
        "_numeric_value",
        expr(f"try_cast(`{column_name}` as double)")
    )

    invalid = df.filter(
        col("_numeric_value").isNull() |
        (col("_numeric_value") <= 0)
    ).drop("_numeric_value").withColumn(
        "reject_reason", lit(reason)
    )

    valid = df.filter(
        col("_numeric_value").isNotNull() &
        (col("_numeric_value") > 0)
    ).drop("_numeric_value")

    return valid, invalid


def reject_invalid_reference(df, reference_column, valid_df,
                             valid_column, reason):
    valid_ids = valid_df.select(
        col(valid_column).alias("_valid_id")
    ).dropDuplicates()

    invalid = df.join(
        valid_ids,
        df[reference_column] == valid_ids["_valid_id"],
        "left_anti"
    ).withColumn(
        "reject_reason", lit(reason)
    )

    valid = df.join(
        valid_ids,
        df[reference_column] == valid_ids["_valid_id"],
        "left_semi"
    )

    return valid, invalid


def combine_rejects(*dataframes):
    result = dataframes[0]

    for df in dataframes[1:]:
        result = result.unionByName(
            df, allowMissingColumns=True
        )

    return result


# =====================================================
# 6. CUSTOMERS VALIDATION
# =====================================================

c_valid, c_missing = reject_missing(
    customers, "customer_id", "Missing customer ID"
)

c_valid, c_duplicates = reject_duplicates(
    c_valid, "customer_id", "Duplicate customer ID"
)

customers_rejected = combine_rejects(
    c_missing, c_duplicates
)


# =====================================================
# 7. PRODUCTS VALIDATION
# =====================================================

p_valid, p_missing = reject_missing(
    products, "product_id", "Missing product ID"
)

p_valid, p_duplicates = reject_duplicates(
    p_valid, "product_id", "Duplicate product ID"
)

p_valid, p_invalid_price = reject_invalid_number(
    p_valid, "price", "Invalid or non-positive product price"
)

products_rejected = combine_rejects(
    p_missing, p_duplicates, p_invalid_price
)


# =====================================================
# 8. ORDERS VALIDATION
# =====================================================

o_valid, o_missing = reject_missing(
    orders, "order_id", "Missing order ID"
)

o_valid, o_duplicates = reject_duplicates(
    o_valid, "order_id", "Duplicate order ID"
)

# Safely parse dates. Invalid dates become NULL.
o_valid = o_valid.withColumn(
    "parsed_date",
    expr("try_to_date(order_date, 'yyyy-MM-dd')")
)

o_invalid_date = o_valid.filter(
    col("parsed_date").isNull()
).withColumn(
    "reject_reason", lit("Invalid order date")
)

o_valid = o_valid.filter(
    col("parsed_date").isNotNull()
).drop(
    "order_date"
).withColumnRenamed(
    "parsed_date", "order_date"
)

# Check customer references
o_valid, o_invalid_customer = reject_invalid_reference(
    o_valid,
    "customer_id",
    c_valid,
    "customer_id",
    "Customer ID does not exist"
)

orders_rejected = combine_rejects(
    o_missing,
    o_duplicates,
    o_invalid_date,
    o_invalid_customer
)


# =====================================================
# 9. ORDER ITEMS VALIDATION
# =====================================================

i_valid, i_missing = reject_missing(
    items, "order_item_id", "Missing order item ID"
)

i_valid, i_duplicates = reject_duplicates(
    i_valid, "order_item_id", "Duplicate order item ID"
)

i_valid, i_invalid_quantity = reject_invalid_number(
    i_valid, "quantity", "Invalid or non-positive quantity"
)

i_valid, i_invalid_unit_price = reject_invalid_number(
    i_valid, "unit_price", "Invalid or non-positive unit price"
)

# Check order references
i_valid, i_invalid_order = reject_invalid_reference(
    i_valid,
    "order_id",
    o_valid,
    "order_id",
    "Order ID does not exist"
)

# Check product references
i_valid, i_invalid_product = reject_invalid_reference(
    i_valid,
    "product_id",
    p_valid,
    "product_id",
    "Product ID does not exist"
)

items_rejected = combine_rejects(
    i_missing,
    i_duplicates,
    i_invalid_quantity,
    i_invalid_unit_price,
    i_invalid_order,
    i_invalid_product
)


# =====================================================
# 10. PAYMENTS VALIDATION
# =====================================================

pay_valid, pay_missing = reject_missing(
    payments, "payment_id", "Missing payment ID"
)

pay_valid, pay_duplicates = reject_duplicates(
    pay_valid, "payment_id", "Duplicate payment ID"
)

pay_valid, pay_invalid_amount = reject_invalid_number(
    pay_valid, "amount", "Invalid or non-positive payment amount"
)

# Check order references
pay_valid, pay_invalid_order = reject_invalid_reference(
    pay_valid,
    "order_id",
    o_valid,
    "order_id",
    "Order ID does not exist"
)

payments_rejected = combine_rejects(
    pay_missing,
    pay_duplicates,
    pay_invalid_amount,
    pay_invalid_order
)


# =====================================================
# 11. WRITE CLEAN DATA TO SILVER LAYER
# =====================================================

customers_output = c_valid
orders_output = o_valid
products_output = p_valid
items_output = i_valid
payments_output = pay_valid


customers_output.write \
    .mode("overwrite") \
    .parquet(silver_path + "customers/")

orders_output.write \
    .mode("overwrite") \
    .parquet(silver_path + "orders/")

products_output.write \
    .mode("overwrite") \
    .parquet(silver_path + "products/")

items_output.write \
    .mode("overwrite") \
    .parquet(silver_path + "order_items/")

payments_output.write \
    .mode("overwrite") \
    .parquet(silver_path + "payments/")


# =====================================================
# 12. WRITE REJECTED DATA
# =====================================================

customers_rejected.write \
    .mode("overwrite") \
    .parquet(rejected_path + "customers/")

orders_rejected.write \
    .mode("overwrite") \
    .parquet(rejected_path + "orders/")

products_rejected.write \
    .mode("overwrite") \
    .parquet(rejected_path + "products/")

items_rejected.write \
    .mode("overwrite") \
    .parquet(rejected_path + "order_items/")

payments_rejected.write \
    .mode("overwrite") \
    .parquet(rejected_path + "payments/")


# =====================================================
# 13. PRINT FINAL RECORD COUNTS
# =====================================================

print("===================================")
print("      SHOPSMART ETL SUMMARY")
print("===================================")

print("CUSTOMERS")
print("Valid:", customers_output.count())
print("Rejected:", customers_rejected.count())

print("-----------------------------------")

print("ORDERS")
print("Valid:", orders_output.count())
print("Rejected:", orders_rejected.count())

print("-----------------------------------")

print("PRODUCTS")
print("Valid:", products_output.count())
print("Rejected:", products_rejected.count())

print("-----------------------------------")

print("ORDER ITEMS")
print("Valid:", items_output.count())
print("Rejected:", items_rejected.count())

print("-----------------------------------")

print("PAYMENTS")
print("Valid:", payments_output.count())
print("Rejected:", payments_rejected.count())

print("===================================")
print("SHOPSMART ETL JOB COMPLETED")
print("===================================")
