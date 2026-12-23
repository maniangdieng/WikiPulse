"""Le notebook du serveur (#100) doit contenir les mêmes requêtes que les scripts de sql/."""

import json
from pathlib import Path

from common.sql import instructions

RACINE = Path(__file__).parent.parent


def test_le_notebook_reprend_les_requetes_de_sql():
    notebook = json.loads((RACINE / "sql/requetes_sql.ipynb").read_text(encoding="utf-8"))
    du_notebook = []
    for cellule in notebook["cells"]:
        source = "".join(cellule["source"])
        if cellule["cell_type"] == "code" and source.startswith('q(r"""'):
            sql = source.removeprefix('q(r"""').removesuffix('""")')
            du_notebook += instructions(sql)

    attendues = []
    for nom in ("analytique.sql", "iceberg_demo.sql"):
        texte = (RACINE / "sql" / nom).read_text(encoding="utf-8")
        texte = texte.replace("CREATE NAMESPACE IF NOT EXISTS lake.demo;\n", "")
        attendues += instructions(texte.replace("lake.demo.dim_wiki", "lake.silver.demo_dim_wiki"))

    assert du_notebook == attendues
