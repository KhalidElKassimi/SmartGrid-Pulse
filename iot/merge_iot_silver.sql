MERGE `${silver_table}` AS stored
USING (
  SELECT @event_id AS event_id, @timestamp_utc AS timestamp_utc, @country_code AS country_code,
    @source AS source, @price AS electricity_price_eur_mwh, ${observation_select}
) AS incoming
ON stored.timestamp_utc = incoming.timestamp_utc AND stored.country_code = incoming.country_code AND stored.is_current
WHEN NOT MATCHED THEN INSERT (
  event_id, timestamp_utc, country_code, source, electricity_price_eur_mwh, ${observation_columns},
  valid_from, valid_to, is_current
) VALUES (
  incoming.event_id, incoming.timestamp_utc, incoming.country_code, incoming.source,
  incoming.electricity_price_eur_mwh, ${observation_values}, CURRENT_TIMESTAMP(), NULL, TRUE
);

SELECT
  stored.event_id AS event_id, stored.source AS source,
  TO_JSON_STRING(stored) AS observation
FROM `${silver_table}` AS stored
WHERE stored.timestamp_utc = @timestamp_utc AND stored.country_code = @country_code AND stored.is_current;
