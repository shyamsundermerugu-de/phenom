# Power BI Data Model – Star Schema

## 1. Objective

Create a Star Schema in Power BI using the curated Gold-layer tables from Amazon Redshift.

## 2. Source Tables

### Dimension Tables

**gold.dim_customer**
- customer_id (Primary Key)
- customer_name
- customer_location

**gold.dim_product**
- product_id (Primary Key)
- product_name
- category

### Fact Table

**gold.fact_sales**
- sales_id
- order_id
- customer_id (Foreign Key)
- product_id (Foreign Key)
- sales_amount
- order_date

Note: Confirm the actual column names against the Gold table definitions before creating relationships.

## 3. Relationships

| Dimension Table | Fact Table | Relationship |
|---|---|---|
| dim_customer.customer_id | fact_sales.customer_id | One-to-Many |
| dim_product.product_id | fact_sales.product_id | One-to-Many |

## 4. Data Model Design

The model follows a Star Schema.

- Dimension tables contain descriptive information.
- Fact table contains business transactions.
- Dimension tables filter the fact table.
- Relationships use single-direction filtering.

## 5. Benefits

1. Better reporting performance.
2. Simplified DAX calculations.
3. Easier filtering and slicing.
4. Improved data organization.
5. Reusable business dimensions.

## 6. Expected Result

Power BI Model View should display:

- dim_customer → fact_sales
- dim_product → fact_sales

Both relationships should have One-to-Many cardinality.