-- Huella del contenido de cada particion mensual de citibike.trips.
--
-- Sirve para demostrar que volver a cargar un mes deja la tabla igual
-- (idempotencia): se corre antes y despues del backfill y se comparan.
--
-- huella: cada fila se convierte a texto JSON, se le saca un hash de 64
-- bits (FARM_FINGERPRINT) y los hashes se combinan con XOR. El resultado
-- no depende del orden de las filas, y si cambia una sola fila cambia la
-- huella. XOR cancela filas identicas que aparezcan en pares; por eso se
-- cuenta tambien ride_ids_distintos, que debe ser igual a filas.
--
-- `citibike.trips` no lleva proyecto: se resuelve en el proyecto por
-- defecto de quien corre la consulta (la consola o `bq --project_id`).
--
-- Lee toda la tabla (~4.65 GiB con seis meses).
SELECT
  source_month,
  COUNT(*) AS filas,
  COUNT(DISTINCT ride_id) AS ride_ids_distintos,
  BIT_XOR(FARM_FINGERPRINT(TO_JSON_STRING(t))) AS huella
FROM `citibike.trips` AS t
WHERE source_month BETWEEN 202606 AND 202611
GROUP BY source_month
ORDER BY source_month;
