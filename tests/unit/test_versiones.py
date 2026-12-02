from datetime import date

from scripts.deduplicar_mediciones import resolver_versiones

SCHEMA = """
    plataforma string,
    video_id string,
    fecha_medicion date,
    version_origen int,
    reproducciones long,
    me_gusta long,
    comentarios long,
    compartidos long,
    _source_file string
"""

V1 = (
    "tiktok", "V000", date(2026, 11, 1),
    1, 1000, 50, 14, 11, "original.csv"
)

V2 = (
    "tiktok", "V000", date(2026, 11, 1),
    2, 950, 47, 13, 10, "correccion.csv"
)


def test_reenvio_identico(spark):
    copia = (*V1[:-1], "reenvio.csv")

    df = spark.createDataFrame([V1, copia], SCHEMA)

    candidatas, reenvios, conflictos, superadas = (
        resolver_versiones(df)
    )

    assert candidatas.count() == 1
    assert reenvios.count() == 1
    assert conflictos.count() == 0
    assert superadas.count() == 0

    assert candidatas.first().reproducciones == 1000


def test_correccion_version_superior(spark):
    df = spark.createDataFrame([V1, V2], SCHEMA)

    candidatas, reenvios, conflictos, superadas = (
        resolver_versiones(df)
    )

    assert candidatas.count() == 1

    fila = candidatas.first()

    assert fila.version_origen == 2
    assert fila.reproducciones == 950
    assert fila.resolution == "CORRECCION"
    assert superadas.count() == 1
    assert conflictos.count() == 0
    assert reenvios.count() == 0


def test_version_antigua_tardia(spark):
    tardia = (*V1[:-1], "reenvio_tardio.csv")

    df = spark.createDataFrame([V2, V1, tardia], SCHEMA)

    candidatas, reenvios, conflictos, superadas = (
        resolver_versiones(df)
    )

    assert candidatas.count() == 1
    assert candidatas.first().version_origen == 2
    assert candidatas.first().reproducciones == 950
    assert reenvios.count() == 1
    assert superadas.count() == 2
    assert conflictos.count() == 0


def test_conflicto_misma_version(spark):
    contradictoria = (
        "tiktok", "V000", date(2026, 11, 1),
        2, 1100, 55, 15, 12, "conflicto.csv"
    )

    df = spark.createDataFrame(
        [V1, V2, contradictoria], SCHEMA
    )

    candidatas, reenvios, conflictos, superadas = (
        resolver_versiones(df)
    )

    assert candidatas.count() == 0
    assert conflictos.count() == 2
    assert superadas.count() == 1
    assert reenvios.count() == 0

    assert all(
        fila.conflict_code
        == "SAME_KEY_VERSION_DIFFERENT_METRICS"
        for fila in conflictos.collect()
    )