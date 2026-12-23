-- CM uploads omit the server. Resolve it once per account only when its syncs agree.
CREATE VIEW trainer_cm_results_with_region AS
WITH account_regions AS (
    SELECT cm.account_id, CASE WHEN COUNT(*) = 1 THEN MIN(server.region)::varchar(16) END AS region
    FROM (SELECT DISTINCT account_id FROM trainer_cm_results) cm
    CROSS JOIN (VALUES ('global'), ('jp')) AS server(region)
    WHERE EXISTS (
        SELECT 1 FROM trainer_inventory_sync i
        WHERE i.account_id = cm.account_id AND i.region = server.region
    ) OR EXISTS (
        SELECT 1 FROM trainer_loh_results l
        WHERE l.account_id = cm.account_id AND l.region = server.region
    ) OR EXISTS (
        SELECT 1 FROM training_runs t
        WHERE t.account_id = cm.account_id AND t.region = server.region
    ) OR EXISTS (
        SELECT 1 FROM trainer_play_rewards p
        WHERE p.account_id = cm.account_id AND p.region = server.region
    )
    GROUP BY cm.account_id
)
SELECT r.*, a.region
FROM trainer_cm_results r
LEFT JOIN account_regions a USING (account_id);
