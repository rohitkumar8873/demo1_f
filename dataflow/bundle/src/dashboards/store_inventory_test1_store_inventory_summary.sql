-- Dashboard: store_inventory_test1_store_inventory_summary
-- Made in DataFlow's Dashboard Builder. NOT part of the pipeline: these are the queries behind
-- each chart. Open this file in the SQL editor to see or rerun them. Charts read Gold tables only.

-- Chart 1: Total Stock Quantity by City and Category (line)
SELECT `store_city` AS label, sum(`total_stock_qty`) AS value FROM `demo1`.`gold`.`store_inventory_test1_store_inventory_summary` GROUP BY `store_city` ORDER BY value DESC LIMIT 10;

-- Chart 2: Average Unit Cost by Category (bar)
SELECT `category` AS label, avg(`avg_unit_cost_inr`) AS value FROM `demo1`.`gold`.`store_inventory_test1_store_inventory_summary` GROUP BY `category` ORDER BY label LIMIT 20;

-- Chart 3: Total Stock Quantity Across All Categories (kpi)
SELECT sum(`total_stock_qty`) AS value FROM `demo1`.`gold`.`store_inventory_test1_store_inventory_summary`;
