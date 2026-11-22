from pathlib import Path
import duckdb

project = Path(__file__).resolve().parents[1]
parquet_pattern = (project / "data" / "lake" / "clean" / "*.parquet").as_posix()
database_file = project / "data" / "warehouse" / "orders.duckdb"

database_file.parent.mkdir(parents=True, exist_ok=True)

connection = duckdb.connect(str(database_file))

connection.execute(f"""
    CREATE OR REPLACE TABLE fact_orders AS
    SELECT *
    FROM read_parquet('{parquet_pattern}')
""")

summary = connection.execute("""
    SELECT
        city,
        COUNT(*) AS order_count,
        ROUND(SUM(revenue), 2) AS total_revenue
    FROM fact_orders
    GROUP BY city
    ORDER BY total_revenue DESC
""").fetchall()

print("Revenue by city:")
for row in summary:
    print(row)

print(f"\nWarehouse created at: {database_file}")
connection.close()