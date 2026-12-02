-- tarea 11: auditoría de solo lectura, ejecutar antes y después de la ingesta para ver como cambian las medidas de las tablas.
SELECT 'bronze_mediciones' AS tabla, COUNT(*) AS filas FROM workspace.lensdata_bronze.mediciones
UNION ALL SELECT 'silver_publicaciones', COUNT(*) FROM workspace.lensdata_silver.publicaciones
UNION ALL SELECT 'silver_mediciones', COUNT(*) FROM workspace.lensdata_silver.mediciones
UNION ALL SELECT 'silver_vigentes', COUNT(*) FROM workspace.lensdata_silver.mediciones_vigentes
UNION ALL SELECT 'silver_rechazados', COUNT(*) FROM workspace.lensdata_silver.rechazados
UNION ALL SELECT 'archivos_procesados', COUNT(*) FROM workspace.lensdata_silver.archivos_procesados
UNION ALL SELECT 'conflictos_version', COUNT(*) FROM workspace.lensdata_silver.conflictos_version
UNION ALL SELECT 'gold_video', COUNT(*) FROM workspace.lensdata_gold.rendimiento_video
UNION ALL SELECT 'gold_categoria', COUNT(*) FROM workspace.lensdata_gold.rendimiento_categoria
UNION ALL SELECT 'gold_plataforma', COUNT(*) FROM workspace.lensdata_gold.rendimiento_plataforma;


-- v2 del día 1 se mantiene; el día 3 se incorpora
SELECT plataforma, video_id, fecha_medicion, version_origen, reproducciones,
       me_gusta, comentarios, compartidos, _source_file
FROM workspace.lensdata_silver.mediciones_vigentes
WHERE plataforma = 'tiktok' AND video_id = 'V000'
ORDER BY fecha_medicion;


SELECT plataforma, categoria, dia_video, videos_publicados, videos_medidos,
       cobertura_pct, reproducciones, interacciones, ROUND(tasa_interaccion, 4) AS tasa_interaccion
FROM workspace.lensdata_gold.rendimiento_categoria
WHERE plataforma = 'tiktok' AND categoria = 'regalos';

SELECT plataforma, dia_video, videos_publicados, videos_medidos, cobertura_pct,
       reproducciones, interacciones, ROUND(tasa_interaccion, 4) AS tasa_interaccion
FROM workspace.lensdata_gold.rendimiento_plataforma
ORDER BY plataforma;

-- historial de operaciones Delta; contrastar con el historial del Job
-- Comando específico de Databricks
-- DESCRIBE HISTORY workspace.lensdata_silver.mediciones_vigentes;
