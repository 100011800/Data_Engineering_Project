USE global_recall_db;

-- Q1. Which product categories have the highest number of recalls?
SELECT
    p.product_category,
    COUNT(r.record_id) AS recall_count
FROM recalls r
JOIN products p ON r.product_id = p.product_id
WHERE p.product_category IS NOT NULL
  AND TRIM(p.product_category) <> ''
GROUP BY p.product_category
ORDER BY recall_count DESC
LIMIT 15;


-- Q2. Which hazards are most frequently reported?
SELECT
    h.hazard_description,
    COUNT(*) AS hazard_count
FROM hazards h
WHERE h.hazard_description IS NOT NULL
  AND TRIM(h.hazard_description) <> ''
GROUP BY h.hazard_description
ORDER BY hazard_count DESC
LIMIT 15;


-- Q3. Which brands are associated with the most recalls?
SELECT
    b.brand_name,
    COUNT(r.record_id) AS recall_count
FROM brands b
JOIN recalls r ON r.brand_id = b.brand_id
GROUP BY b.brand_id, b.brand_name
HAVING COUNT(r.record_id) > 1
ORDER BY recall_count DESC
LIMIT 15;


-- Q4. How do product recalls change over time?
SELECT
    YEAR(recall_date) AS recall_year,
    MONTH(recall_date) AS recall_month,
    COUNT(*) AS recall_count
FROM recalls
WHERE recall_date IS NOT NULL
GROUP BY YEAR(recall_date), MONTH(recall_date)
ORDER BY recall_year, recall_month;


-- Q5. Which countries of origin appear most frequently in recalled products?
SELECT
    p.country_of_origin,
    COUNT(r.record_id) AS recall_count
FROM products p
JOIN recalls r ON r.product_id = p.product_id
WHERE p.country_of_origin IS NOT NULL
  AND TRIM(p.country_of_origin) <> ''
GROUP BY p.country_of_origin
ORDER BY recall_count DESC
LIMIT 15;


-- Q6. What types of corrective actions are most commonly recommended?
SELECT
    CASE
        WHEN LOWER(h.corrective_action) LIKE '%refund%'
            THEN 'Refund'
        WHEN LOWER(h.corrective_action) LIKE '%replace%'
            OR LOWER(h.corrective_action) LIKE '%replacement%'
            THEN 'Replacement'
        WHEN LOWER(h.corrective_action) LIKE '%repair%'
            THEN 'Repair'
        WHEN LOWER(h.corrective_action) LIKE '%stop using%'
            OR LOWER(h.corrective_action) LIKE '%discontinue%'
            THEN 'Stop using product'
        WHEN LOWER(h.corrective_action) LIKE '%return%'
            THEN 'Return product'
        WHEN h.corrective_action IS NULL
            OR TRIM(h.corrective_action) = ''
            THEN 'Not provided'
        ELSE 'Other corrective action'
    END AS corrective_action_type,
    COUNT(*) AS record_count
FROM hazards h
GROUP BY corrective_action_type
ORDER BY record_count DESC;


-- Q7. How complete are recall notices across different sources?
SELECT
    s.source_name,
    COUNT(r.record_id) AS total_recalls,
    ROUND(AVG(r.completeness_score), 2) AS avg_completeness_score,
    SUM(r.has_media = 1) AS recalls_with_media,
    SUM(h.hazard_description IS NOT NULL
        AND TRIM(h.hazard_description) <> '') AS recalls_with_hazard,
    SUM(h.corrective_action IS NOT NULL
        AND TRIM(h.corrective_action) <> '') AS recalls_with_corrective_action,
    ROUND(100.0 * SUM(r.has_media = 1)
        / NULLIF(COUNT(r.record_id), 0), 2) AS media_coverage_pct
FROM recalls r
JOIN sources s ON r.source_id = s.source_id
LEFT JOIN hazards h ON r.record_id = h.record_id
GROUP BY s.source_id, s.source_name
ORDER BY avg_completeness_score DESC;
