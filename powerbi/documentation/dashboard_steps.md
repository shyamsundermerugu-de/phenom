# Power BI Dashboard Implementation

## 1. Dashboard Objective

Create an interactive Retail Sales Analytics Dashboard using curated Gold-layer data from Amazon Redshift.

## 2. Dashboard Name

Retail Sales Analytics Dashboard

## 3. KPI Cards

Create the following KPI cards:

| KPI | DAX Measure |
|---|---|
| Total Revenue | Total Revenue |
| Total Orders | Total Orders |
| Total Customers | Total Customers |
| Total Products | Total Products |

## 4. Dashboard Visualizations

### Visual 1: Revenue by Product
- Visual: Clustered Bar Chart
- Axis: Product Name
- Values: Total Revenue

### Visual 2: Revenue by Customer
- Visual: Bar Chart
- Axis: Customer Name
- Values: Total Revenue

### Visual 3: Revenue by Category
- Visual: Donut Chart
- Legend: Product Category
- Values: Total Revenue

### Visual 4: Sales Trend
- Visual: Line Chart
- X-axis: Order Date
- Y-axis: Total Revenue

## 5. Slicers

Add interactive slicers for:

- Customer Name
- Product Category
- Order Date

## 6. Dashboard Formatting

- Add dashboard title.
- Use consistent colors and formatting.
- Display currency values appropriately.
- Enable useful data labels.
- Align KPI cards and charts.
- Add appropriate chart titles.

## 7. Expected Outcome

An interactive dashboard that helps business users analyze:

- Overall sales performance.
- Customer purchasing behavior.
- Product performance.
- Category-wise revenue.
- Sales trends over time.

## 8. Validation

Verify that dashboard totals match the corresponding Gold-layer SQL results.