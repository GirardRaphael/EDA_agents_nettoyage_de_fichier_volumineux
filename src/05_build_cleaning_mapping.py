"""
05_build_cleaning_mapping.py
----------------------------

Transforme le rapport de variantes (04) en un mapping éditable :

    reports/cleaning_mapping.csv
        variante,canonique,valider

Workflow attendu :
  1. Ce script génère la première version du mapping (proposition automatique).
  2. L'utilisateur OUVRE le CSV (Excel, libreoffice, vscode) et :
       - corrige les "canonique" mal choisis,
       - met `valider=1` sur chaque ligne à appliquer (par défaut 1),
       - met `valider=0` sur les fausses correspondances à ignorer.
  3. Le script 06_clean_file.py consomme ce mapping pour réécrire le CSV.

C'est ce pattern qui garantit la contrainte "pas de correction automatique
sans validation". Le mapping est l'artefact de contrôle humain entre la
détection et l'application.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from utils import (  # noqa: E402
    VARIANTS_REPORT_CSV,
    CLEANING_MAPPING_CSV,
    CLEANING_DECISIONS_MD,
    CSV_ENCODING,
    write_markdown_section,
    ensure_dirs,
    log,
)


def build_mapping(variants_df: pd.DataFrame) -> pd.DataFrame:
    """Construit le DataFrame variante→canonique à partir du rapport 04.

    On exclut les lignes où variante == canonique (rien à faire). On garde
    une colonne `valider` à 1 par défaut : l'utilisateur peut la mettre à 0
    pour annuler une correction sans avoir à supprimer la ligne.
    """
    df = variants_df.copy()
    df = df[df["variante"] != df["canonique_propose"]].copy()

    mapping = pd.DataFrame(
        {
            "variante": df["variante"].astype(str),
            "canonique": df["canonique_propose"].astype(str),
            "valider": 1,
            "groupe_id": df["groupe_id"],
            "n_occurrences": df["n_occurrences"],
            "similarite": df["similarite"],
        }
    )

    # Si la même variante apparaît plusieurs fois (rare mais possible si
    # un cluster est mal formé), on garde la première occurrence — le
    # mapping doit être univoque.
    mapping = mapping.drop_duplicates(subset=["variante"], keep="first")
    mapping = mapping.sort_values(
        ["groupe_id", "n_occurrences"], ascending=[True, False], kind="stable"
    ).reset_index(drop=True)
    return mapping


def main() -> int:
    ensure_dirs()
    if not VARIANTS_REPORT_CSV.exists():
        log(
            f"ERREUR : {VARIANTS_REPORT_CSV} introuvable. "
            "Lance d'abord 04_detect_text_variants.py."
        )
        return 1

    variants = pd.read_csv(VARIANTS_REPORT_CSV, encoding=CSV_ENCODING)
    if variants.empty:
        log("Le rapport de variantes est vide — aucune correction à proposer.")
        # On crée tout de même un fichier vide avec l'en-tête pour que 06
        # puisse fonctionner sans erreur.
        pd.DataFrame(
            columns=["variante", "canonique", "valider", "groupe_id",
                     "n_occurrences", "similarite"]
        ).to_csv(CLEANING_MAPPING_CSV, index=False, encoding=CSV_ENCODING)
        return 0

    mapping = build_mapping(variants)
    mapping.to_csv(CLEANING_MAPPING_CSV, index=False, encoding=CSV_ENCODING)
    log(
        f"Mapping écrit : {CLEANING_MAPPING_CSV} "
        f"({len(mapping):,} correspondances proposées)."
    )

    # Trace de décision en markdown — historise les choix du pipeline.
    body = (
        f"- Source : `{VARIANTS_REPORT_CSV.name}`\n"
        f"- Cible  : `{CLEANING_MAPPING_CSV.name}`\n"
        f"- Correspondances proposées : **{len(mapping):,}**\n"
        f"- Statut par défaut : `valider=1` (toutes appliquées sauf annulation).\n\n"
        "### Action humaine attendue\n\n"
        "1. Ouvrir `cleaning_mapping.csv`.\n"
        "2. Vérifier la colonne `canonique` pour chaque variante.\n"
        "3. Mettre `valider=0` pour les correspondances à ignorer.\n"
        "4. Sauvegarder, puis lancer `06_clean_file.py`.\n"
    )
    write_markdown_section(
        CLEANING_DECISIONS_MD,
        title="Construction du mapping de nettoyage",
        body=body,
        append=False,
    )
    log(f"Décisions tracées dans : {CLEANING_DECISIONS_MD}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
