# tests/ — tests unitaires et contrôles

```bash
python -m pytest              # tous les tests (Java 17 ou 21 requis pour Spark)
python -m pytest -m "not spark"   # sans Spark, rapide
```

- Un fichier par module testé : `test_<module>.py`.
- Les tests qui utilisent la fixture `spark` portent le marqueur `@pytest.mark.spark`.
- `test_common.py` sert d'exemple.
