"""
01_inspect_file.py
------------------

Inspection initiale du CSV brut produit par 00_convert_xlsx_to_csv.py.

Objectif : produire un rapport synthétique du fichier sans le charger
entièrement en mémoire.

Métriques calculées en streaming :
  - Nombre total de lignes.
  - Liste des colonnes et type inféré (échantillon non vide du 1er chunk).
  - Mémoire moyenne d'un chunk (proxy de la taille du dataset complet).
  - Aperçu (head) des 10 premières lignes.

Sortie :
    reports/eda_report.md  (section "Inspection initiale")
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from utils import (  # noqa: E402
    RAW_CSV,
    EDA_REPORT_MD,
    CHUNK_SIZE,
    iter_csv_chunks,
    write_markdown_section,
    df_to_markdown,
    ensure_dirs,
    log,
)


def inspect(path: Path) -> dict:
    """Parcourt le CSV par chunks et collecte les statistiques d'inventaire.

    On garde uniquement des compteurs et un échantillon : aucune accumulation
    de DataFrame complet, donc empreinte mémoire constante.
    """
    log(f"Lecture chunkée de {path.name} (chunksize={CHUNK_SIZE:,})")

    total_rows = 0
    chunk_count = 0
    total_mem = 0  # somme des mémoires de chaque chunk (en octets)
    columns: list[str] = []
    head_sample: pd.DataFrame | None = None

    for chunk in iter_csv_chunks(path):
        chunk_count += 1
        total_rows += len(chunk)
        # memory_usage(deep=True) inclut la taille réelle des chaînes.
        total_mem += int(chunk.memory_usage(deep=True).sum())

        if not columns:
            columns = list(chunk.columns)
            head_sample = chunk.head(10).copy()

    avg_chunk_mem_mb = (total_mem / chunk_count) / (1024 ** 2) if chunk_count else 0
    # Extrapolation grossière : taille_chunk × nb_chunks ≈ RAM nécessaire
    # pour charger tout le fichier d'un coup (justifie le chunking).
    estimated_full_mb = total_mem / (1024 ** 2)

    return {
        "n_rows": total_rows,
        "n_columns": len(columns),
        "columns": columns,
        "n_chunks": chunk_count,
        "avg_chunk_mem_mb": avg_chunk_mem_mb,
        "estimated_full_mb": estimated_full_mb,
        "head": head_sample,
    }


def build_markdown_body(stats: dict) -> str:
    """Met en forme les statistiques en Markdown lisible."""
    lines: list[str] = []
    lines.append(f"- **Lignes (hors en-tête)** : {stats['n_rows']:,}")
    lines.append(f"- **Colonnes** : {stats['n_columns']}")
    lines.append(f"- **Chunks lus** : {stats['n_chunks']} (chunksize={CHUNK_SIZE:,})")
    lines.append(
        f"- **Mémoire moyenne / chunk** : {stats['avg_chunk_mem_mb']:.1f} Mo"
    )
    lines.append(
        f"- **Mémoire totale estimée (chargement complet)** : "
        f"{stats['estimated_full_mb']:.1f} Mo"
    )

    lines.append("\n### Colonnes\n")
    for i, col in enumerate(stats["columns"], 1):
        lines.append(f"{i}. `{col}`")

    lines.append("\n### Aperçu (10 premières lignes)\n")
    head = stats["head"]
    if head is not None and not head.empty:
        lines.append(df_to_markdown(head, max_rows=10))
    else:
        lines.append("_Fichier vide ou échantillon indisponible._")

    return "\n".join(lines)


def main() -> int:
    ensure_dirs()
    if not RAW_CSV.exists():
        log(
            f"ERREUR : {RAW_CSV} introuvable. "
            "Lance d'abord 00_convert_xlsx_to_csv.py."
        )
        return 1

    stats = inspect(RAW_CSV)
    body = build_markdown_body(stats)

    # append=False : ce script ouvre toujours le rapport. Les scripts
    # suivants ajouteront leurs propres sections en mode append.
    write_markdown_section(
        EDA_REPORT_MD,
        title="Inspection initiale",
        body=body,
        append=False,
    )
    log(f"Rapport écrit : {EDA_REPORT_MD}")
    log(
        f"Résumé : {stats['n_rows']:,} lignes, "
        f"{stats['n_columns']} colonnes, {stats['n_chunks']} chunks."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
