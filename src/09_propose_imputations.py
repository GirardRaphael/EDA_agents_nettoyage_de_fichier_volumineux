"""
09_propose_imputations.py
-------------------------

Propose des mappings d'imputation pour les valeurs manquantes (Niveau 2).

Aucune valeur n'est modifiée dans les données ici : on génère 4 CSV éditables
dans `reports/`, chacun avec une colonne `valider` pour permettre une revue
humaine (cf. UI Streamlit).

Mappings produits :

  1. bn_inference.csv
       recipient_legal_name → recipient_business_number
       Quand un même nom légal apparaît plusieurs fois avec et sans BN,
       on propose le BN observé.

  2. recipient_type_inference.csv
       recipient_legal_name → recipient_type (mode du groupe)
       Quand le type est connu pour ≥ 80% des occurrences d'un même nom,
       on propose ce type pour les autres.

  3. province_inference.csv
       Premier caractère du code postal → province (PROVINCE_FROM_FSA)
       Inférence directe par lookup, pour les lignes où province est NA
       et postal présent.

  4. translation_memory.csv
       Pour chaque paire EN/FR de colonnes bilingues, on garde la
       traduction observée. Permet de compléter une langue manquante
       quand l'autre est connue.
"""

from __future__ import annotations

import sys
from collections import Counter, defaultdict
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from utils import (  # noqa: E402
    RAW_CSV,
    BN_INFERENCE_CSV,
    RECIPIENT_TYPE_INFERENCE_CSV,
    PROVINCE_INFERENCE_CSV,
    TRANSLATION_MEMORY_CSV,
    EDA_REPORT_MD,
    CSV_ENCODING,
    PROVINCE_FROM_FSA,
    iter_csv_chunks,
    normalize_bn,
    write_markdown_section,
    ensure_dirs,
    log,
)


# Colonnes utilisées pour les inférences. Fail-soft : si une colonne est
# absente du fichier, on saute juste l'inférence correspondante.
COL_LEGAL_NAME = "recipient_legal_name_final"   # variant le plus stable
COL_LEGAL_NAME_FALLBACK = "recipient_legal_name"
COL_BN = "recipient_business_number"
COL_RECIPIENT_TYPE = "recipient_type"
COL_POSTAL = "recipient_postal_code"
COL_PROVINCE = "recipient_province_clean"

# Paires bilingues à mémoriser.
BILINGUAL_PAIRS: list[tuple[str, str]] = [
    ("prog_name_en", "prog_name_fr"),
    ("prog_purpose_en", "prog_purpose_fr"),
    ("agreement_title_en", "agreement_title_fr"),
    ("description_en", "description_fr"),
    ("expected_results_en", "expected_results_fr"),
    ("additional_information_en", "additional_information_fr"),
]

# Seuil de confiance pour proposer une imputation par mode du groupe.
MODE_CONFIDENCE_THRESHOLD = 0.80


def _empty(value) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and pd.isna(value):
        return True
    return str(value).strip() == ""


def collect(path: Path) -> dict:
    """Streame le CSV et accumule les compteurs nécessaires aux 4 inférences.

    Empreinte mémoire : O(noms_uniques + paires_bilingues_uniques). Comme
    le fichier ne contient que ~16k orgs uniques et ~500 programmes,
    ça reste très petit.
    """
    # Pour BN inference : pour chaque legal_name, on garde Counter[BN].
    bn_per_name: dict[str, Counter] = defaultdict(Counter)
    # Pour recipient_type : pour chaque legal_name, Counter[type].
    type_per_name: dict[str, Counter] = defaultdict(Counter)
    # Pour province : on n'a rien à pré-calculer (lookup direct), mais on
    # collecte les couples (postal_fsa, province_actuelle_ou_NA) pour
    # estimer combien de lignes seraient affectées.
    postal_for_missing_province: Counter = Counter()
    # Pour translation memory : par paire de colonnes, dict en→fr.
    translation: dict[tuple[str, str], dict[str, Counter]] = {
        pair: defaultdict(Counter) for pair in BILINGUAL_PAIRS
    }

    log("Streaming pour collecter les bases d'imputation")
    n_rows = 0
    for chunk in iter_csv_chunks(path):
        n_rows += len(chunk)
        cols = set(chunk.columns)

        # Nom légal de référence (fallback si la colonne _final n'existe pas).
        name_col = (
            COL_LEGAL_NAME if COL_LEGAL_NAME in cols
            else COL_LEGAL_NAME_FALLBACK if COL_LEGAL_NAME_FALLBACK in cols
            else None
        )

        # 1. BN ↔ name
        if name_col and COL_BN in cols:
            for nm, bn in zip(chunk[name_col], chunk[COL_BN]):
                if _empty(nm):
                    continue
                nm_s = str(nm).strip()
                bn_norm, ok = normalize_bn(bn)
                if ok and bn_norm:
                    bn_per_name[nm_s][bn_norm] += 1

        # 2. Type ↔ name
        if name_col and COL_RECIPIENT_TYPE in cols:
            for nm, t in zip(chunk[name_col], chunk[COL_RECIPIENT_TYPE]):
                if _empty(nm) or _empty(t):
                    continue
                type_per_name[str(nm).strip()][str(t).strip().upper()] += 1

        # 3. Postal → province (uniquement quand province manque)
        if COL_POSTAL in cols and COL_PROVINCE in cols:
            for p, pr in zip(chunk[COL_POSTAL], chunk[COL_PROVINCE]):
                if _empty(pr) and not _empty(p):
                    first = str(p).strip().upper()[:1]
                    if first in PROVINCE_FROM_FSA:
                        postal_for_missing_province[first] += 1

        # 4. Translation memory
        for en_col, fr_col in BILINGUAL_PAIRS:
            if en_col in cols and fr_col in cols:
                store = translation[(en_col, fr_col)]
                for en_v, fr_v in zip(chunk[en_col], chunk[fr_col]):
                    if _empty(en_v) or _empty(fr_v):
                        continue
                    store[str(en_v).strip()][str(fr_v).strip()] += 1

    return {
        "n_rows": n_rows,
        "bn_per_name": bn_per_name,
        "type_per_name": type_per_name,
        "postal_for_missing_province": postal_for_missing_province,
        "translation": translation,
        "name_col_used": name_col,
    }


def build_bn_mapping(bn_per_name: dict[str, Counter]) -> pd.DataFrame:
    """Quand un nom a un BN dominant, on le propose pour les lignes sans BN."""
    rows = []
    for name, counts in bn_per_name.items():
        if not counts:
            continue
        bn, n = counts.most_common(1)[0]
        total = sum(counts.values())
        confidence = n / total
        rows.append(
            {
                "recipient_legal_name": name,
                "recipient_business_number_propose": bn,
                "n_occurrences_observees": n,
                "n_total_lignes_avec_bn_pour_ce_nom": total,
                "confiance": round(confidence, 3),
                "valider": 1 if confidence >= MODE_CONFIDENCE_THRESHOLD else 0,
            }
        )
    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.sort_values("confiance", ascending=False).reset_index(drop=True)
    return df


def build_type_mapping(type_per_name: dict[str, Counter]) -> pd.DataFrame:
    """Idem pour recipient_type."""
    rows = []
    for name, counts in type_per_name.items():
        if not counts:
            continue
        t, n = counts.most_common(1)[0]
        total = sum(counts.values())
        confidence = n / total
        rows.append(
            {
                "recipient_legal_name": name,
                "recipient_type_propose": t,
                "n_occurrences_observees": n,
                "n_total_lignes_avec_type_pour_ce_nom": total,
                "confiance": round(confidence, 3),
                "valider": 1 if confidence >= MODE_CONFIDENCE_THRESHOLD else 0,
            }
        )
    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.sort_values("confiance", ascending=False).reset_index(drop=True)
    return df


def build_province_mapping(stats: Counter) -> pd.DataFrame:
    """Mapping FSA → province (déterministe, basé sur Postes Canada)."""
    rows = []
    for fsa_letter, province in sorted(PROVINCE_FROM_FSA.items()):
        rows.append(
            {
                "fsa_letter": fsa_letter,
                "province_proposee": province,
                "n_lignes_concernees": int(stats.get(fsa_letter, 0)),
                "confiance": 1.0,
                "valider": 1,
            }
        )
    return pd.DataFrame(rows)


def build_translation_memory(
    translation: dict[tuple[str, str], dict[str, Counter]]
) -> pd.DataFrame:
    """Aplati toutes les paires EN→FR observées avec leur fréquence."""
    rows = []
    for (en_col, fr_col), store in translation.items():
        for en_v, fr_counts in store.items():
            if not fr_counts:
                continue
            fr_v, n = fr_counts.most_common(1)[0]
            total = sum(fr_counts.values())
            confidence = n / total
            rows.append(
                {
                    "colonne_en": en_col,
                    "colonne_fr": fr_col,
                    "valeur_en": en_v,
                    "valeur_fr_proposee": fr_v,
                    "n_occurrences": n,
                    "n_total_avec_traduction": total,
                    "confiance": round(confidence, 3),
                    "valider": 1 if confidence >= MODE_CONFIDENCE_THRESHOLD else 0,
                }
            )
    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.sort_values(
            ["colonne_en", "n_occurrences"], ascending=[True, False]
        ).reset_index(drop=True)
    return df


def main() -> int:
    ensure_dirs()
    if not RAW_CSV.exists():
        log(f"ERREUR : {RAW_CSV} introuvable.")
        return 1

    data = collect(RAW_CSV)
    log(f"Collecte terminée sur {data['n_rows']:,} lignes.")
    log(f"Colonne nom légal utilisée : {data['name_col_used']!r}")

    bn_df = build_bn_mapping(data["bn_per_name"])
    type_df = build_type_mapping(data["type_per_name"])
    prov_df = build_province_mapping(data["postal_for_missing_province"])
    trans_df = build_translation_memory(data["translation"])

    bn_df.to_csv(BN_INFERENCE_CSV, index=False, encoding=CSV_ENCODING)
    type_df.to_csv(RECIPIENT_TYPE_INFERENCE_CSV, index=False, encoding=CSV_ENCODING)
    prov_df.to_csv(PROVINCE_INFERENCE_CSV, index=False, encoding=CSV_ENCODING)
    trans_df.to_csv(TRANSLATION_MEMORY_CSV, index=False, encoding=CSV_ENCODING)

    log(f"  bn_inference            : {len(bn_df):,} lignes → {BN_INFERENCE_CSV.name}")
    log(f"  recipient_type_inference: {len(type_df):,} lignes → {RECIPIENT_TYPE_INFERENCE_CSV.name}")
    log(f"  province_inference      : {len(prov_df):,} lignes → {PROVINCE_INFERENCE_CSV.name}")
    log(f"  translation_memory      : {len(trans_df):,} lignes → {TRANSLATION_MEMORY_CSV.name}")

    body = (
        f"- **bn_inference** : {len(bn_df):,} propositions  "
        f"(`{BN_INFERENCE_CSV.name}`)\n"
        f"- **recipient_type_inference** : {len(type_df):,} propositions  "
        f"(`{RECIPIENT_TYPE_INFERENCE_CSV.name}`)\n"
        f"- **province_inference** : {len(prov_df):,} entrées FSA  "
        f"(`{PROVINCE_INFERENCE_CSV.name}`)\n"
        f"- **translation_memory** : {len(trans_df):,} entrées EN↔FR  "
        f"(`{TRANSLATION_MEMORY_CSV.name}`)\n\n"
        f"_Seuil de confiance auto-validation : {MODE_CONFIDENCE_THRESHOLD:.0%}_  \n"
        "Édite les colonnes `valider` dans chaque CSV (ou via l'UI) "
        "avant de lancer `10_apply_quality_fixes.py`."
    )
    write_markdown_section(
        EDA_REPORT_MD,
        title="Propositions d'imputation (Niveau 2)",
        body=body,
        append=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
