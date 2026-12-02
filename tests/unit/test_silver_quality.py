from datetime import date

from scripts.silver_quality import (
    transform_mediciones,
    transform_publicaciones,
)

PUB_SCHEMA = """
    plataforma string,
    video_id string,
    fecha_publicacion string,
    categoria string,
    titulo string,
    _source_file string
"""

MED_SCHEMA = """
    plataforma string,
    video_id string,
    fecha_medicion string,
    version_origen string,
    reproducciones string,
    me_gusta string,
    comentarios string,
    compartidos string,
    _source_file string
"""


def test_normalizacion_publicaciones(spark, config):
    raw = spark.createDataFrame([
        (" TikTok ", "v000", "2026-11-01",
         "Regalos ", "Video 1", "test.csv")
    ], PUB_SCHEMA)

    validas, rechazadas, conflictos = (
        transform_publicaciones(raw, config)
    )

    fila = validas.first()

    assert fila.plataforma == "tiktok"
    assert fila.video_id == "V000"
    assert fila.categoria == "regalos"
    assert fila.fecha_publicacion == date(2026, 11, 1)
    assert rechazadas.count() == 0
    assert conflictos.count() == 0


def test_copia_identica(spark, config):
    raw = spark.createDataFrame([
        ("tiktok", "V000", "2026-11-01",
         "regalos", "Video 1", "a.csv"),
        ("tiktok", "V000", "2026-11-01",
         "regalos", "Video 1", "b.csv"),
    ], PUB_SCHEMA)

    validas, rechazadas, conflictos = (
        transform_publicaciones(raw, config)
    )

    assert validas.count() == 1
    assert rechazadas.count() == 1
    assert conflictos.count() == 0

    assert (
        "IDENTICAL_PUBLICATION_COPY"
        in rechazadas.first().reason_codes
    )


def test_publicaciones_conflictivas(spark, config):
    raw = spark.createDataFrame([
        ("tiktok", "V000", "2026-11-01",
         "regalos", "Video 1", "a.csv"),
        ("tiktok", "V000", "2026-11-02",
         "regalos", "Video 1", "b.csv"),
    ], PUB_SCHEMA)

    validas, rechazadas, conflictos = (
        transform_publicaciones(raw, config)
    )

    assert validas.count() == 0
    assert rechazadas.count() == 2
    assert conflictos.count() == 1

    assert all(
        "CONFLICTING_PUBLICATION" in fila.reason_codes
        for fila in rechazadas.collect()
    )


def test_calidad_mediciones(spark, config):
    publicaciones = spark.createDataFrame([
        ("tiktok", "V000", date(2026, 11, 1))
    ], """
        plataforma string,
        video_id string,
        fecha_publicacion date
    """)

    conflictos = spark.createDataFrame(
        [],
        "plataforma string, video_id string"
    )

    raw = spark.createDataFrame([
        ("tiktok", "V000", "2026-11-01",
         "1", "1000", "50", "14", "11", "valido.csv"),

        ("tiktok", "V000", "2026-11-02",
         "1", "1200", "60", "", "13", "nulo.csv"),

        ("tiktok", "V000", "2026-11-03",
         "1", "1500", "75", "pendiente", "15", "texto.csv"),

        ("tiktok", "V000", "2026-11-04",
         "1", "1700", "85", "24", "-1", "negativo.csv"),

        ("tiktok", "V999", "2026-11-03",
         "1", "100", "5", "1", "1", "desconocido.csv"),
    ], MED_SCHEMA)

    validas, rechazadas = transform_mediciones(
        raw, publicaciones, conflictos, config
    )

    assert validas.count() == 1
    assert validas.first().reproducciones == 1000

    errores = {
        fila.source_file: fila.reason_codes
        for fila in rechazadas.collect()
    }

    assert len(errores) == 4
    assert "REQUIRED_FIELD" in errores["nulo.csv"]
    assert "INVALID_NUMBER" in errores["texto.csv"]
    assert "NEGATIVE_METRIC" in errores["negativo.csv"]
    assert "UNKNOWN_VIDEO" in errores["desconocido.csv"]