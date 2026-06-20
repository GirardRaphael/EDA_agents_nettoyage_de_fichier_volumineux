"""
04_detect_text_variants.py
--------------------------

Détection des variantes orthographiques pour les noms d'organismes
(et toute colonne texte similaire).

Pipeline :

  1. Pass chunké : on accumule un dictionnaire {valeur_originale → count}
     pour la colonne organisme. C'est compact : même un fichier de 10M de
     lignes ne contient en général que quelques milliers de noms uniques.

  2. Normalisation : on applique normalize_text() à chaque valeur unique
     pour obtenir une "clé canonique" (suppression accents, casse,
     ponctuation). Cela règle déjà 80% des cas (UQAM / U.Q.A.M.).

  3. Fuzzy clustering : pour les normalisées qui restent distinctes mais
     très proches (ex. "uqam" vs "universite du quebec a montreal"), on
     utilise rapidfuzz.process.extract avec un seuil élevé (~88) pour
     proposer un regroupement.

Sortie :
    reports/organization_variants_report.csv
        Colonnes : groupe_id, canonique_propose, variante, n_occurrences,
                   similarite (vs canonique).
        Ce CSV est l'INPUT du script 05 qui le transforme en mapping
        éditable manuellement avant le nettoyage effectif (06).
"""

from __future__ import annotations

import sys
from collections import Counter
from pathlib import Path

import pandas as pd
from rapidfuzz import fuzz, process

sys.path.insert(0, str(Path(__file__).resolve().parent))
from utils import (  # noqa: E402
    RAW_CSV,
    VARIANTS_REPORT_CSV,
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


# Seuil de similarité RapidFuzz (0-100). 88 = équilibré : capture
# "universite du quebec a montreal" ≈ "u du q a montreal" mais évite
# de fusionner "ministere education" avec "ministere environnement".
FUZZY_THRESHOLD: int = 88

# Au-delà de cette taille on échantillonne pour éviter une explosion
# combinatoire (le matching est O(n²) sur les clés normalisées).
MAX_UNIQUE_FOR_FUZZY: int = 20_000


def collect_unique_values(path: Path, column: str) -> Counter:
    """Streame le CSV et retourne le compteur {valeur: nb_occurrences}."""
    counter: Counter = Counter()
    log(f"Collecte des valeurs uniques de la colonne {column!r}")
    for chunk in iter_csv_chunks(path, usecols=[column]):
        # Exclut les NA et les chaînes vides — pas pertinent pour les variantes.
        series = chunk[column].dropna().astype(str).str.strip()
        series = series[series != ""]
        counter.update(series.tolist())
    return counter


def cluster_variants(
    counter: Counter, threshold: int = FUZZY_THRESHOLD
) -> list[dict]:
    """Regroupe les valeurs proches en utilisant la clé normalisée + fuzzy.

    Algorithme :
      a) Regroupement déterministe par clé normalisée (étape rapide qui
         règle la majorité des variantes triviales).
      b) Pour les clés normalisées encore distinctes, on les confronte deux
         à deux via token_set_ratio (RapidFuzz). Ce ratio est robuste à
         l'ordre des mots et à la longueur, idéal pour "UQAM" vs
         "Université du Québec à Montréal".
      c) On choisit comme "canonique proposé" la variante la plus fréquente
         du cluster (max count) — c'est la convention métier la plus utile.
    """
    # ---- étape (a) : buckets par clé normalisée
    buckets: dict[str, list[tuple[str, int]]] = {}
    for value, n in counter.items():
        key = normalize_text(value)
        if not key:
            continue
        buckets.setdefault(key, []).append((value, n))

    log(f"{len(buckets)} clés normalisées distinctes (sur {len(counter)} valeurs brutes)")

    # ---- étape (b) : fuzzy entre clés normalisées
    norm_keys = list(buckets.keys())
    n_keys = len(norm_keys)

    if n_keys > MAX_UNIQUE_FOR_FUZZY:
        log(
            f"AVERTISSEMENT : {n_keys:,} clés > seuil {MAX_UNIQUE_FOR_FUZZY:,}. "
            "On ignore l'étape fuzzy pour éviter une explosion O(n²). "
            "Le rapport reflètera uniquement le regroupement par clé normalisée."
        )
        fuzzy_groups: list[list[str]] = [[k] for k in norm_keys]
    else:
        # Union-find léger : chaque clé est mappée à un représentant.
        parent: dict[str, str] = {k: k for k in norm_keys}

        def find(x: str) -> str:
            while parent[x] != x:
                parent[x] = parent[parent[x]]  # path compression
                x = parent[x]
            return x

        def union(a: str, b: str) -> None:
            ra, rb = find(a), find(b)
            if ra != rb:
                parent[rb] = ra

        # Pour chaque clé, on cherche ses voisins très similaires.
        # process.extract est très rapide (Cython) et inclut un cutoff.
        for i, key in enumerate(norm_keys):
            matches = process.extract(
                key,
                norm_keys,
                scorer=fuzz.token_set_ratio,
                score_cutoff=threshold,
                limit=10,
            )
            for match_key, score, _ in matches:
                if match_key != key:
                    union(key, match_key)
            if (i + 1) % 1000 == 0:
                log(f"  fuzzy matching… {i + 1:,}/{n_keys:,}")

        # Récupère les composantes connexes.
        groups: dict[str, list[str]] = {}
        for k in norm_keys:
            root = find(k)
            groups.setdefault(root, []).append(k)
        fuzzy_groups = list(groups.values())

    # ---- étape (c) : construction du rapport
    report_rows: list[dict] = []
    for group_id, group_keys in enumerate(fuzzy_groups, start=1):
        # Toutes les variantes du groupe (en remontant via buckets).
        variants: list[tuple[str, int]] = []
        for k in group_keys:
            variants.extend(buckets[k])
        # Canonique = variante la plus fréquente.
        canonical, _ = max(variants, key=lambda t: t[1])

        # Skip les groupes singleton sans variante alternative (rien à corriger).
        if len(variants) <= 1:
            continue

        for variant, n in variants:
            # Similarité textuelle entre la variante et le canonique proposé.
            sim = int(fuzz.token_set_ratio(variant, canonical))
            report_rows.append(
                {
                    "groupe_id": group_id,
                    "canonique_propose": canonical,
                    "variante": variant,
                    "n_occurrences": n,
                    "similarite": sim,
                }
            )

    return report_rows


def main() -> int:
    ensure_dirs()
    if not RAW_CSV.exists():
        log(f"ERREUR : {RAW_CSV} introuvable.")
        return 1

    # Détection de la colonne organisme depuis le premier chunk (peu coûteux).
    first_chunk = next(iter_csv_chunks(RAW_CSV))
    org_col = detect_org_column(first_chunk.columns)
    if org_col is None:
        log(
            "ERREUR : aucune colonne 'organisme/bénéficiaire' détectée. "
            "Édite utils.DEFAULT_ORG_COLUMN_CANDIDATES."
        )
        return 2
    log(f"Colonne organisme détectée : {org_col!r}")

    counter = collect_unique_values(RAW_CSV, org_col)
    log(f"{len(counter):,} valeurs uniques avant clustering.")

    rows = cluster_variants(counter, threshold=FUZZY_THRESHOLD)
    report = pd.DataFrame(rows)

    if not report.empty:
        report = report.sort_values(
            ["groupe_id", "n_occurrences"],
            ascending=[True, False],
            kind="stable",
        ).reset_index(drop=True)

    report.to_csv(VARIANTS_REPORT_CSV, index=False, encoding=CSV_ENCODING)
    log(f"Rapport CSV : {VARIANTS_REPORT_CSV}")

    n_groups = report["groupe_id"].nunique() if not report.empty else 0
    n_variants = len(report)

    body_parts = [
        f"- **Colonne analysée** : `{org_col}`",
        f"- **Seuil fuzzy** : {FUZZY_THRESHOLD}",
        f"- **Valeurs uniques avant regroupement** : {len(counter):,}",
        f"- **Groupes de variantes détectés** : {n_groups:,}",
        f"- **Variantes listées (lignes du rapport)** : {n_variants:,}",
        "",
        "### Aperçu des groupes (top 30 lignes)",
        "",
        df_to_markdown(report.head(30), max_rows=30) if not report.empty
        else "_Aucune variante détectée (le fichier semble déjà cohérent)._",
        "",
        f"_Rapport complet : `{VARIANTS_REPORT_CSV.name}`_",
        "",
        "> Étape suivante : `05_build_cleaning_mapping.py` va transformer ce "
        "rapport en mapping éditable manuellement avant le nettoyage effectif.",
    ]
    write_markdown_section(
        EDA_REPORT_MD,
        title="Variantes de noms d'organismes",
        body="\n".join(body_parts),
        append=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
