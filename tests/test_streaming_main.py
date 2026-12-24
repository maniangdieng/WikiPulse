"""Point d'entrée du serveur (#98) : une seule session, indicateurs et archive démarrés ensemble."""

from unittest.mock import MagicMock

from spark.streaming import main as point_entree


def test_une_session_pour_les_indicateurs_et_l_archive(monkeypatch):
    spark, appels = MagicMock(), []
    monkeypatch.delenv("STREAMING_SORTIE", raising=False)
    monkeypatch.setattr(point_entree, "creer_spark", lambda nom, cfg, conf: spark)
    monkeypatch.setattr(
        point_entree.streaming_job,
        "demarrer_indicateurs",
        lambda s, cfg, sorties: appels.append(("indicateurs", s, sorties)),
    )
    monkeypatch.setattr(
        point_entree.flux_silver,
        "demarrer_archive",
        lambda s, cfg, max_offsets: appels.append(("archive", s, max_offsets)),
    )

    point_entree.main()

    assert appels == [
        ("indicateurs", spark, ("elasticsearch", "iceberg")),
        ("archive", spark, 20_000),
    ]
    spark.streams.awaitAnyTermination.assert_called_once()
