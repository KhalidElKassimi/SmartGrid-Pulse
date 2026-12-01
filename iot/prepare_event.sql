MERGE `${staging_table}` AS stored
USING (
  SELECT @event_id AS event_id, @timestamp_utc AS timestamp_utc, @country_code AS country_code,
    @source AS source, @schema_version AS schema_version, @prepared_at AS prepared_at,
    ${observation_select}
) AS incoming
ON stored.timestamp_utc = incoming.timestamp_utc AND stored.event_id = incoming.event_id
WHEN NOT MATCHED THEN INSERT (
  event_id, timestamp_utc, country_code, source, schema_version, prepared_at, ${observation_columns}
) VALUES (
  incoming.event_id, incoming.timestamp_utc, incoming.country_code, incoming.source, incoming.schema_version,
  incoming.prepared_at, ${observation_values}
);
