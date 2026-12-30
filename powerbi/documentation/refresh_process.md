# Power BI Data Refresh Process

## 1. Objective

Document the process of refreshing Power BI reports with the latest data from Amazon Redshift Gold tables.

## 2. Data Flow

Source Data → Bronze → Silver → Gold → Power BI

## 3. Refresh Process

1. Open Power BI Desktop.
2. Open the Retail Sales Analytics report.
3. Verify the Amazon Redshift connection.
4. Navigate to the Home tab.
5. Click Refresh.
6. Wait for the refresh to complete.
7. Verify the updated data in the dashboard.
8. Compare important totals against Redshift SQL queries.

## 4. Refresh Validation

Validate the following:

- Total Revenue
- Total Orders
- Total Customers
- Product-wise Revenue
- Category-wise Revenue

## 5. Scheduled Refresh

For automated refresh:

1. Publish the report to Power BI Service.
2. Configure the required gateway or supported cloud connection.
3. Configure data source credentials.
4. Set the scheduled refresh frequency.
5. Monitor refresh history.

## 6. Error Handling

- Check Redshift connectivity.
- Verify database credentials.
- Check source table availability.
- Review Power BI refresh errors.
- Validate data types and schema changes.

## 7. Expected Outcome

Power BI reports should display refreshed and validated Gold-layer data.

## 8. Status

Refresh procedure documented. Actual refresh validation to be recorded after implementation.