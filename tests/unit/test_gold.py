from datetime import date

import pytest
from pyspark.sql import functions as F

from scripts.gold_metrics import generar_gold


@pytest.fixture
def datos_gold(spark):
    p = date(2026, 11, 1)
    d3 = date(2026, 11, 3)

    publicaciones = spark.createDataFrame([
        ("tiktok", "V000", p, "regalos", "A"),
        ("tiktok", "V001", p, "regalos", "B"),
        ("tiktok", "V002", p, "regalos", "C"),
        ("tiktok", "V003", p, "regalos", "D"),
        ("instagram", "V000", p, "belleza", "E"),
    ], """
        plataforma string,
        video_id string,
        fecha_publicacion date,
        categoria string,
        titulo string
    """)

    mediciones = spark.createDataFrame([
        ("tiktok", "V000", p, 2, 50, 5, 0, 0),
        ("tiktok", "V000", d3, 1, 100, 8, 1, 1),
        ("tiktok", "V001", d3, 1, 300, 10, 3, 2),
        ("tiktok", "V002", p, 1, 100, 5, 0, 0),
        ("tiktok", "V003", d3, 1, 0, 1, 0, 0),
    ], """
        plataforma string,
        video_id string,
        fecha_medicion date,
        version_origen int,
        reproducciones long,
        me_gusta long,
        comentarios long,
        compartidos long
    """)

    return publicaciones, mediciones


def test_metricas_gold(datos_gold):
    publicaciones, mediciones = datos_gold

    resultado = generar_gold(publicaciones, mediciones)

    video = resultado["rendimiento_video"]
    categorias = resultado["rendimiento_categoria"]
    plataformas = resultado["rendimiento_plataforma"]

    assert video.count() == 5

    regalos = categorias.filter(
        F.col("categoria") == "regalos"
    ).first()

    assert regalos.videos_publicados == 4
    assert regalos.videos_medidos == 3
    assert regalos.videos_con_tasa == 2
    assert regalos.videos_sin_medicion == 1
    assert regalos.videos_sin_tasa == 1
    assert regalos.reproducciones == 400
    assert regalos.interacciones == 25
    assert regalos.tasa_interaccion == pytest.approx(6.25)
    assert regalos.cobertura_pct == pytest.approx(75.0)

    cero = video.filter(
        F.col("reproducciones") == 0
    ).first()

    assert cero.tasa_interaccion is None

    instagram = plataformas.filter(
        F.col("plataforma") == "instagram"
    ).first()

    assert instagram.videos_medidos == 0
    assert instagram.tasa_interaccion is None


def test_publicaciones_duplicadas(datos_gold):
    publicaciones, mediciones = datos_gold

    duplicadas = publicaciones.unionByName(
        publicaciones.limit(1)
    )

    with pytest.raises(
        ValueError, match="Claves duplicadas en publicaciones"
    ):
        generar_gold(duplicadas, mediciones)


def test_mediciones_duplicadas(datos_gold):
    publicaciones, mediciones = datos_gold

    duplicadas = mediciones.unionByName(
        mediciones.limit(1)
    )

    with pytest.raises(
        ValueError,
        match="Claves duplicadas en mediciones vigentes"
    ):
        generar_gold(publicaciones, duplicadas)


def test_video_desconocido(datos_gold):
    publicaciones, mediciones = datos_gold

    desconocido = mediciones.limit(1).withColumn(
        "video_id", F.lit("V999")
    )

    with pytest.raises(
        ValueError,
        match="Hay mediciones vigentes sin publicación válida"
    ):
        generar_gold(publicaciones, desconocido)