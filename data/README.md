# Datos de LensData

La muestra es sintética: 40 publicaciones de TikTok e Instagram, cuatro categorías y 12 días de mediciones (1–12 de noviembre de 2026). Los CSV iniciales se generan con [generar_datos.py](../scripts/generar_datos.py).

| Carpeta | Registros | Propósito |
|---|---:|---|
| [publicaciones](sample/publicaciones/) | 40 | Catálogo de vídeos, fechas, títulos y categorías. Incluye espacios y mayúsculas para probar normalización. |
| [lote_01](sample/lote_01/) | 40 | Primera ingesta. Incluye un comentario vacío y un espacio final en una métrica. |
| [lote_02](sample/lote_02/) | 40 | Carga incremental. Incluye `pendiente` en comentarios y un valor negativo en compartidos. |
| [lote_03](sample/lote_03/) | 391 | Diez CSV de 39 filas y una medición de V999, que no existe en el catálogo. Se omite TikTok V000 desde el tercer día. |
| [lote_reenvio](sample/lote_reenvio/) | 1 | Copia idéntica de la versión 1 de TikTok V000, para probar duplicados. |
| [lote_correccion](sample/lote_correccion/) | 1 | Versión 2 de la primera medición de TikTok V000: 950 reproducciones en lugar de 1000. |
| [lote_auditoria](sample/lote_auditoria/) | 2 | Nueva medición del tercer día y reenvío de v1 para comprobar el trigger y la actualización de Gold. |
| [lote_recuperacion](sample/lote_recuperacion/) | 1 válido + 1 de prueba | Dos variantes de una misma medición del cuarto día: cabecera incorrecta y corregida, para probar Repair run. |

Se conservan ambos CSV de recuperación como evidencia, pero **solo el corregido debe permanecer en la carpeta de recepción normal**. El incorrecto se utiliza exclusivamente para provocar el fallo controlado y se retira antes de reparar el Job.

Tras la recuperación se obtienen 476 mediciones en Bronze, 472 válidas en Silver intermedia, 4 rechazadas y 469 mediciones vigentes. Las publicaciones se cargan por separado.
