"""Code partagé par tous les modules WikiPulse (configuration, journalisation, Spark).

Règle : ce paquet ne dépend que de la bibliothèque standard, sauf `common.spark`
qui importe pyspark à l'appel. Le producteur et l'API peuvent donc l'importer sans Spark.
"""
