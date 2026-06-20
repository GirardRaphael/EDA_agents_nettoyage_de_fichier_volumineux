"""
02_missingvalues.py
-------------------

Analyse des valeurs manquantes en streaming.

Stratégie : pour chaque chunk, on incrémente un compteur de NA par colonne
et un compteur total de lignes. À la fin, on calcule le pourcentage de NA.
Aucun DataFrame entier n'est jamais matérialisé en mémoire.

En plus des NA "vrais" (NaN), on traite comme manquantes les chaînes vides
ou ne contenant que des espaces — fréquentes dans les exports Excel.

Sorties :
  - reports/missing_values_report.csv  (colonne, n_manquants, pct_manquants)
  - section "Valeurs manquantes" ajoutée à reports/eda_report.md
"""

from __future__ import annotations

import sys
from collections import defaultdict
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from utils import (  # noqa: E402
    RAW_CSV,
    MISSING_REPORT_CSV,
    EDA_REPORT_MD,
    CHUNK_SIZE,
    CSV_ENCODING,
    iter_csv_chunks,
    write_markdown_section,
    df_to_markdown,
    ensure_dirs,
    log,
)


def is_missing_series(s: pd.Series) -> pd.Series:
    """Considère NaN et chaînes 'vides' (après strip) comme manquant."""
    # Comme on lit en dtype=str, NaN apparaît quand la cellule est absente.
    # Une cellule contenant '' ou '   ' doit aussi compter comme manquante.
    return s.isna() | s.astype(str).str.strip().eq("")


def count_missing(path: Path) -> tuple[int, dict[str, int], list[str]]:
    """Streame le CSV et retourne (n_lignes_totales, {col: n_na}, ordre colonnes)."""
    na_counts: dict[str, int] = defaultdict(int)
    total_rows = 0
    columns_order: list[str] = []

    log(f"Comptage des manquants (chunksize={CHUNK_SIZE:,})")
    for chunk in iter_csv_chunks(path):
        if not columns_order:
            columns_order = list(chunk.columns)
        total_rows += len(chunk)
        for col in chunk.columns:
            na_counts[col] += int(is_missing_series(chunk[col]).sum())

    return total_rows, dict(na_counts), columns_order


def build_report_df(
    total_rows: int,
    na_counts: dict[str, int],
    columns_order: list[str],
) -> pd.DataFrame:
    """Construit un DataFrame trié par % manquant décroissant."""
    rows = []
    for col in columns_order:
        n_na = na_counts.get(col, 0)
        pct = (n_na / total_rows * 100) if total_rows else 0.0
        rows.append(
            {
                "colonne": col,
                "n_manquants": n_na,
                "pct_manquants": round(pct, 2),
                "n_lignes_total": total_rows,
            }
        )
    df = pd.DataFrame(rows)
    df = df.sort_values("pct_manquants", ascending=False, kind="stable")
    return df.reset_index(drop=True)


def main() -> int:
    ensure_dirs()
    if not RAW_CSV.exists():
        log(f"ERREUR : {RAW_CSV} introuvable. Lance d'abord 00 puis 01.")
        return 1

    total_rows, na_counts, columns_order = count_missing(RAW_CSV)
    report = build_report_df(total_rows, na_counts, columns_order)

    report.to_csv(MISSING_REPORT_CSV, index=False, encoding=CSV_ENCODING)
    log(f"CSV écrit : {MISSING_REPORT_CSV}")

    # Section Markdown : top 20 colonnes les plus impactées + total.
    top = report.head(20)
    body_parts = [
        f"- **Lignes totales analysées** : {total_rows:,}",
        f"- **Colonnes inspectées** : {len(report)}",
        "",
        "### Top 20 des colonnes avec le plus de valeurs manquantes",
        "",
        df_to_markdown(top, max_rows=20),
        "",
        f"_Rapport complet : `{MISSING_REPORT_CSV.name}`_",
    ]
    write_markdown_section(
        EDA_REPORT_MD,
        title="Valeurs manquantes",
        body="\n".join(body_parts),
        append=True,
    )
    log("Rapport Markdown mis à jour.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
