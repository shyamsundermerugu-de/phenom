# Power BI Setup and Redshift Connection

## 1. Objective

Connect Microsoft Power BI Desktop to Amazon Redshift to access curated Gold-layer tables for business reporting.

## 2. Prerequisites

- Microsoft Power BI Desktop
- Amazon Redshift database
- Redshift endpoint
- Database name
- Database username and password
- Network access to Redshift

## 3. Connection Steps

1. Open Power BI Desktop.
2. Select Home → Get Data.
3. Search for Amazon Redshift.
4. Select the Amazon Redshift connector.
5. Enter the Redshift server endpoint.
6. Enter port number 5439.
7. Enter the database name.
8. Select Import mode.
9. Choose Database authentication.
10. Enter database credentials.
11. Click Connect.

## 4. Gold Tables

Import the following reporting tables:

- gold.dim_customer
- gold.dim_product
- gold.fact_sales

## 5. Data Connectivity

**Connection Type:** Amazon Redshift

**Connector:** Power BI Amazon Redshift

**Storage Mode:** Import

## 6. Expected Result

Power BI should successfully connect to Redshift and display the three Gold-layer tables in the Navigator.

## 7. Security

- Never commit database passwords.
- Never upload AWS access keys.
- Use authorized database credentials.
- Follow project access policies.

## 8. Status

Connection documentation prepared. Actual connection and validation to be recorded after implementation.