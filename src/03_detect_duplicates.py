"""
03_detect_duplicates.py
-----------------------

Détection des doublons en streaming, sans matérialiser tout le fichier.

Deux niveaux de détection sont calculés en parallèle :

  1. Doublons EXACTS : toutes les colonnes identiques. On hash chaque ligne
     (SHA-1 sur la concaténation normalisée des valeurs) et on compte les
     collisions. Mémoire : O(nb de hashes uniques), beaucoup plus petit que
     le fichier lui-même.

  2. Doublons sur CLÉ MÉTIER : combinaison de colonnes susceptibles
     d'identifier un même octroi (id/numéro + date + montant + organisme).
     Utile car les vrais doublons applicatifs varient parfois sur une
     virgule de description mais pas sur la clé métier.

IMPORTANT : ce script ne supprime rien. Il produit un rapport pour validation
humaine, conformément à la contrainte "pas de correction sans rapport".

Sortie :
    reports/duplicates_report.csv
        - 1 ligne par groupe de doublon avec : type, clé, nb_occurrences
"""

from __future__ import annotations

import hashlib
import sys
from collections import Counter
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from utils import (  # noqa: E402
    RAW_CSV,
    DUPLICATES_REPORT_CSV,
    EDA_REPORT_MD,
    CHUNK_SIZE,
    CSV_ENCODING,
    iter_csv_chunks,
    normalize_text,
    detect_org_column,
    write_markdown_section,
    df_to_markdown,
    ensure_dirs,
    log,
)


# Colonnes "candidates" pour construire une clé métier. On en prend
# l'intersection avec les colonnes réelles du fichier à l'exécution.
BUSINESS_KEY_CANDIDATES: tuple[str, ...] = (
    # identifiants potentiels
    "Numéro de l'octroi", "Numéro d'octroi", "ID", "Id", "Identifiant",
    # date
    "Date de l'octroi", "Date d'octroi", "Date",
    # montant
    "Montant accordé", "Montant", "Valeur",
)


def hash_row(values) -> str:
    """Hash stable et compact d'une ligne pour la détection exacte.

    On normalise chaque cellule (strip + lower + suppression accents) afin
    que deux lignes "identiques au sens humain" tombent dans le même bucket
    même si elles diffèrent par la casse ou un accent.
    """
    payload = "||".join(normalize_text(v) for v in values)
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()


def resolve_business_keys(columns: list[str]) -> list[str]:
    """Retourne la liste effective des colonnes clé-métier présentes."""
    cols_lower = {c.lower(): c for c in columns}
    keys: list[str] = []
    for cand in BUSINESS_KEY_CANDIDATES:
        if cand in columns:
            keys.append(cand)
        elif cand.lower() in cols_lower:
            keys.append(cols_lower[cand.lower()])
    # Ajoute la colonne organisme si trouvée (utile pour la clé métier).
    org_col = detect_org_column(columns)
    if org_col and org_col not in keys:
        keys.append(org_col)
    return keys


def detect(path: Path) -> tuple[Counter, Counter, list[str], int]:
    """Streame le CSV et retourne (cnt_exact, cnt_metier, biz_cols, n_rows)."""
    exact_counter: Counter = Counter()
    business_counter: Counter = Counter()
    business_keys: list[str] = []
    total_rows = 0

    log(f"Détection des doublons (chunksize={CHUNK_SIZE:,})")
    for chunk in iter_csv_chunks(path):
        if not business_keys:
            business_keys = resolve_business_keys(list(chunk.columns))
            log(f"Clé métier utilisée : {business_keys or '(aucune trouvée)'}")

        total_rows += len(chunk)

        # 1) Doublons exacts : hash sur la totalité des colonnes.
        for row in chunk.itertuples(index=False, name=None):
            exact_counter[hash_row(row)] += 1

        # 2) Doublons sur clé métier (si on a au moins une colonne clé).
        if business_keys:
            sub = chunk[business_keys].astype(str)
            for row in sub.itertuples(index=False, name=None):
                key = "||".join(normalize_text(v) for v in row)
                business_counter[key] += 1

    return exact_counter, business_counter, business_keys, total_rows


def build_report(
    exact_counter: Counter,
    business_counter: Counter,
    business_keys: list[str],
) -> pd.DataFrame:
    """Garde uniquement les groupes ayant > 1 occurrence."""
    rows: list[dict] = []

    for h, n in exact_counter.items():
        if n > 1:
            rows.append(
                {
                    "type": "exact_row",
                    "cle": h,           # hash, pas la valeur (économie d'espace)
                    "colonnes_cle": "<toutes>",
                    "n_occurrences": n,
                }
            )

    cle_label = " | ".join(business_keys) if business_keys else ""
    for k, n in business_counter.items():
        if n > 1:
            rows.append(
                {
                    "type": "business_key",
                    "cle": k,
                    "colonnes_cle": cle_label,
                    "n_occurrences": n,
                }
            )

    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.sort_values(
            ["type", "n_occurrences"], ascending=[True, False], kind="stable"
        ).reset_index(drop=True)
    return df


def main() -> int:
    ensure_dirs()
    if not RAW_CSV.exists():
        log(f"ERREUR : {RAW_CSV} introuvable.")
        return 1

    exact_cnt, biz_cnt, biz_keys, n_rows = detect(RAW_CSV)
    report = build_report(exact_cnt, biz_cnt, biz_keys)
    report.to_csv(DUPLICATES_REPORT_CSV, index=False, encoding=CSV_ENCODING)

    n_exact_groups = int((report["type"] == "exact_row").sum()) if not report.empty else 0
    n_biz_groups = int((report["type"] == "business_key").sum()) if not report.empty else 0
    # Une "duplicate row" = toutes les occurrences au-delà de la première.
    n_exact_dupes = int(
        report.loc[report["type"] == "exact_row", "n_occurrences"].sub(1).sum()
        if not report.empty
        else 0
    )

    body_parts = [
        f"- **Lignes totales** : {n_rows:,}",
        f"- **Groupes de doublons exacts** : {n_exact_groups:,}",
        f"- **Lignes en trop dues aux doublons exacts** : {n_exact_dupes:,}",
        f"- **Groupes de doublons sur clé métier** : {n_biz_groups:,}",
        f"- **Colonnes de la clé métier** : "
        + (", ".join(f"`{c}`" for c in biz_keys) if biz_keys else "_aucune détectée_"),
        "",
        "### Aperçu des doublons (top 20)",
        "",
        df_to_markdown(report.head(20), max_rows=20) if not report.empty else "_Aucun doublon détecté._",
        "",
        f"_Rapport complet : `{DUPLICATES_REPORT_CSV.name}`_",
        "",
        "> ⚠️ Aucune ligne n'est supprimée à ce stade. La déduplication "
        "effective a lieu dans `06_clean_file.py`, après validation humaine.",
    ]
    write_markdown_section(
        EDA_REPORT_MD,
        title="Doublons",
        body="\n".join(body_parts),
        append=True,
    )
    log(f"Rapport écrit : {DUPLICATES_REPORT_CSV}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
