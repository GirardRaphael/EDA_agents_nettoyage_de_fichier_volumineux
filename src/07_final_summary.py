"""
07_final_summary.py
-------------------

Synthèse comparative avant/après le nettoyage.

Pour chaque fichier (RAW puis CLEANED), on calcule en streaming :
  - Nombre de lignes.
  - Nombre de valeurs manquantes (toutes colonnes confondues).
  - Nombre d'organismes uniques (colonne détectée par detect_org_column).

On reporte tout dans la section finale de `reports/eda_report.md`.

Ce script est volontairement strict : il échoue si l'un des deux fichiers
manque. C'est le contrôle de cohérence de fin de pipeline.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from utils import (  # noqa: E402
    RAW_CSV,
    CLEANED_CSV,
    EDA_REPORT_MD,
    CHUNK_SIZE,
    iter_csv_chunks,
    detect_org_column,
    write_markdown_section,
    ensure_dirs,
    log,
)


def summarize(path: Path) -> dict:
    """Retourne {n_rows, n_missing, n_unique_orgs} pour un CSV (streaming)."""
    n_rows = 0
    n_missing = 0
    org_col: str | None = None
    unique_orgs: set[str] = set()

    for chunk in iter_csv_chunks(path):
        if org_col is None:
            org_col = detect_org_column(chunk.columns)
        n_rows += len(chunk)
        # Missing = NaN ou chaîne vide (cohérent avec 02_missingvalues).
        is_na = chunk.isna() | chunk.astype(str).apply(lambda s: s.str.strip().eq(""))
        n_missing += int(is_na.values.sum())

        if org_col is not None:
            vals = chunk[org_col].dropna().astype(str).str.strip()
            vals = vals[vals != ""]
            # On accumule un set ; pour de l'ordre du million d'orgs ça
            # reste raisonnable (chaînes courtes). Sinon, passer à
            # hyperloglog si la cardinalité dépasse 10M.
            unique_orgs.update(vals.unique().tolist())

    return {
        "n_rows": n_rows,
        "n_missing": n_missing,
        "n_unique_orgs": len(unique_orgs),
        "org_column": org_col,
    }


def main() -> int:
    ensure_dirs()
    if not RAW_CSV.exists():
        log(f"ERREUR : {RAW_CSV} introuvable.")
        return 1
    if not CLEANED_CSV.exists():
        log(
            f"ERREUR : {CLEANED_CSV} introuvable. "
            "Lance d'abord 06_clean_file.py."
        )
        return 2

    log("Résumé avant nettoyage…")
    before = summarize(RAW_CSV)
    log("Résumé après nettoyage…")
    after = summarize(CLEANED_CSV)

    def delta(b: int, a: int) -> str:
        d = a - b
        sign = "+" if d > 0 else ""
        pct = (d / b * 100) if b else 0.0
        return f"{sign}{d:,} ({sign}{pct:.2f}%)"

    body = (
        "| Métrique | Avant | Après | Delta |\n"
        "|---|---:|---:|---:|\n"
        f"| Lignes | {before['n_rows']:,} | {after['n_rows']:,} | "
        f"{delta(before['n_rows'], after['n_rows'])} |\n"
        f"| Valeurs manquantes (toutes colonnes) | {before['n_missing']:,} | "
        f"{after['n_missing']:,} | {delta(before['n_missing'], after['n_missing'])} |\n"
        f"| Organismes uniques | {before['n_unique_orgs']:,} | "
        f"{after['n_unique_orgs']:,} | "
        f"{delta(before['n_unique_orgs'], after['n_unique_orgs'])} |\n"
        "\n"
        f"_Colonne organisme utilisée (avant)_ : `{before['org_column']}`  \n"
        f"_Colonne organisme utilisée (après)_ : `{after['org_column']}`\n"
    )

    write_markdown_section(
        EDA_REPORT_MD,
        title="Synthèse finale (avant / après)",
        body=body,
        append=True,
    )
    log(f"Synthèse écrite dans : {EDA_REPORT_MD}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
