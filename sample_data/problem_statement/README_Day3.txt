CAR MANUFACTURING DAY 3 INCREMENTAL FACT DATA (SYNTHETIC)

Processing batch: DAY3, 2026-12-17. Apply AFTER the original Day 1 sample and the Day 2 fact incremental batch. Transaction dates may be earlier than processing dates.

Fact_Production: 0 inserts, 2 updates, 1 delete. PO00020 updates a Day 2 newly completed order; PO00012 corrects an existing Day 1 order; PO00018 removes an erroneously posted completed production record. PO00018 has no sale in Day 1 or Day 2.

Fact_Sales: 2 inserts (INV00016, INV00017), 1 update (INV00014 originally inserted on Day 2), 1 delete (INV00010 from Day 1).

Keys: Production (production_order_id, vin); Sales (invoice_id, invoice_line_no). UPDATE/INSERT rows are full after-images; DELETE rows contain prior values for audit and should remove or soft-delete the matching Gold row.

Expected reconciliation: Production insert=0 update=2 delete=1; Sales insert=2 update=1 delete=1. If Gold started with 18 completed production rows and 13 sales rows on Day 1, after Day 2 it has 20 production and 14 sales; after Day 3 it has 19 production and 14 sales (physical delete assumption).

Resolve VIN, plant, dealer, date and primary defect natural keys against dimensions. Defect codes NONE and PAINT require corresponding Dim_Defect members. The source data is fabricated for interview/testing use.
