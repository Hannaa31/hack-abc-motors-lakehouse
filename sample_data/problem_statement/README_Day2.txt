CAR MANUFACTURING - DAY 2 INCREMENTAL FACT LOAD (SYNTHETIC)

Day 2 is a processing batch (2026-12-16), not the next transaction calendar day. This batch applies to the previously supplied Day 1 sample data.

Fact_Production: 2 INSERTs (PO00019, PO00020 newly completed since Day 1, when they were in progress) and 1 UPDATE (PO00006 corrected actual hours and defect/rework measures). Day 1 gold is assumed to contain only completed orders.
Fact_Sales: 2 INSERTs (INV00014, INV00015), 1 UPDATE (INV00005 discount correction), 1 DELETE (INV00008 cancelled invoice).

Merge keys: Fact_Production = production_order_id + vin; Fact_Sales = invoice_id + invoice_line_no. Resolve natural dimension keys (vin, plant_code, dealer_code, primary_defect_code, dates) to surrogate keys in Gold. 'NONE' should map to a No Defect dimension member.

CDC semantics: INSERT/UPDATE contain complete after-images. DELETE contains the prior values for audit; remove or soft-delete the matching Gold fact. Process once per batch with deduplication by key and latest change_timestamp.

Expected reconciliation: Production 2 inserted / 1 updated / 0 deleted; Sales 2 inserted / 1 updated / 1 deleted. No new dimension members are required if existing Day 1 vehicle/dealer/plant/date dimensions are populated.
