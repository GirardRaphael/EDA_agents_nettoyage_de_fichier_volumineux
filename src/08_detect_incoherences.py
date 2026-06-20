"""
08_detect_incoherences.py
-------------------------

Détecte les valeurs incohérentes ligne par ligne, en streaming.

Aucune correction n'est appliquée ici : on collecte des "incidents qualité"
dans un rapport CSV qui pourra être passé en revue (manuellement ou via
l'UI Streamlit).

Catégories détectées :

  - postal_invalid       : code postal qui ne matche pas A1A 1A1.
  - date_unparsable      : date qui ne peut pas être interprétée.
  - date_out_of_range    : date plausible côté format mais hors [1990, 2030].
  - date_inverted        : start_date > end_date.
  - amount_non_numeric   : montant qui n'est pas convertible en float.
  - amount_negative      : montant < 0 (suspect pour une subvention).
  - currency_orphan      : foreign_currency_value sans _type ou inversement.
  - province_invalid     : province hors vocabulaire canadien.
  - province_postal_mismatch : 1ère lettre du postal ≠ province.

Sortie :
    reports/quality_issues_report.csv
        Colonnes : ligne_index, ref_number, type_incident, colonne,
                   valeur_actuelle, detail, correction_suggeree
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from utils import (  # noqa: E402
    RAW_CSV,
    QUALITY_ISSUES_CSV,
    EDA_REPORT_MD,
    CHUNK_SIZE,
    CSV_ENCODING,
    PROVINCE_FROM_FSA,
    CANADIAN_PROVINCES,
    iter_csv_chunks,
    normalize_postal_code,
    normalize_date,
    normalize_amount,
    write_markdown_section,
    df_to_markdown,
    ensure_dirs,
    log,
)


# Colonnes ciblées par les checks. Si une colonne est absente du fichier
# (autre source de données), le check est silencieusement sauté.
COL_REF = "ref_number"
COL_START = "agreement_start_date"
COL_END = "agreement_end_date"
COL_AMOUNT = "agreement_value"
COL_FOREIGN_AMOUNT = "foreign_currency_value"
COL_FOREIGN_TYPE = "foreign_currency_type"
COL_POSTAL = "recipient_postal_code"
COL_PROVINCE = "recipient_province_clean"


def _make_issue(
    row_idx: int,
    ref: str,
    typ: str,
    col: str,
    val,
    detail: str,
    suggestion: str = "",
) -> dict:
    return {
        "ligne_index": row_idx,
        "ref_number": ref,
        "type_incident": typ,
        "colonne": col,
        "valeur_actuelle": "" if pd.isna(val) else str(val),
        "detail": detail,
        "correction_suggeree": suggestion,
    }


def detect_in_chunk(chunk: pd.DataFrame, base_index: int) -> list[dict]:
    """Applique l'ensemble des checks sur un chunk. Retourne la liste d'incidents.

    `base_index` est l'index absolu de la première ligne du chunk dans le
    fichier complet — sert à recoller les ligne_index dans la sortie.
    """
    incidents: list[dict] = []
    cols = set(chunk.columns)

    # Iteration par ligne — c'est l'opération naturellement la plus
    # coûteuse mais on reste dans un chunk (max ~CHUNK_SIZE lignes).
    for offset, row in enumerate(chunk.itertuples(index=False)):
        i = base_index + offset
        ref = getattr(row, COL_REF, "") if COL_REF in cols else ""

        # ---- Code postal ------------------------------------------------
        if COL_POSTAL in cols:
            v = getattr(row, COL_POSTAL)
            if v and not (isinstance(v, float) and pd.isna(v)):
                normed, ok = normalize_postal_code(v)
                if not ok and normed is not None:
                    incidents.append(_make_issue(
                        i, ref, "postal_invalid", COL_POSTAL, v,
                        "Ne matche pas le format canadien A1A 1A1.",
                    ))

        # ---- Province ---------------------------------------------------
        if COL_PROVINCE in cols:
            prov = getattr(row, COL_PROVINCE)
            if prov and not (isinstance(prov, float) and pd.isna(prov)):
                prov_clean = str(prov).strip().upper()
                if prov_clean not in CANADIAN_PROVINCES:
                    incidents.append(_make_issue(
                        i, ref, "province_invalid", COL_PROVINCE, prov,
                        f"Hors vocabulaire canadien {sorted(CANADIAN_PROVINCES)}.",
                    ))

        # ---- Cohérence province / postal --------------------------------
        if COL_POSTAL in cols and COL_PROVINCE in cols:
            postal = getattr(row, COL_POSTAL)
            prov = getattr(row, COL_PROVINCE)
            if (postal and prov
                    and not (isinstance(postal, float) and pd.isna(postal))
                    and not (isinstance(prov, float) and pd.isna(prov))):
                first = str(postal).strip().upper()[:1]
                expected = PROVINCE_FROM_FSA.get(first)
                prov_clean = str(prov).strip().upper()
                if expected and expected != prov_clean:
                    incidents.append(_make_issue(
                        i, ref, "province_postal_mismatch", COL_PROVINCE, prov,
                        f"Postal commence par '{first}' → attendu {expected}, "
                        f"observé {prov_clean}.",
                        suggestion=expected,
                    ))

        # ---- Dates ------------------------------------------------------
        start_iso = end_iso = None
        if COL_START in cols:
            v = getattr(row, COL_START)
            iso, ok = normalize_date(v)
            if v and not (isinstance(v, float) and pd.isna(v)):
                if iso is None:
                    incidents.append(_make_issue(
                        i, ref, "date_unparsable", COL_START, v,
                        "Date non parsable.",
                    ))
                elif not ok:
                    incidents.append(_make_issue(
                        i, ref, "date_out_of_range", COL_START, v,
                        f"Date hors plage plausible [1990, 2030] : {iso}.",
                    ))
            start_iso = iso

        if COL_END in cols:
            v = getattr(row, COL_END)
            iso, ok = normalize_date(v)
            if v and not (isinstance(v, float) and pd.isna(v)):
                if iso is None:
                    incidents.append(_make_issue(
                        i, ref, "date_unparsable", COL_END, v,
                        "Date non parsable.",
                    ))
                elif not ok:
                    incidents.append(_make_issue(
                        i, ref, "date_out_of_range", COL_END, v,
                        f"Date hors plage plausible [1990, 2030] : {iso}.",
                    ))
            end_iso = iso

        if start_iso and end_iso and start_iso > end_iso:
            incidents.append(_make_issue(
                i, ref, "date_inverted", f"{COL_START}/{COL_END}",
                f"{start_iso}/{end_iso}",
                "Date de début postérieure à la date de fin.",
            ))

        # ---- Montant principal ------------------------------------------
        if COL_AMOUNT in cols:
            v = getattr(row, COL_AMOUNT)
            num, ok = normalize_amount(v)
            if v and not (isinstance(v, float) and pd.isna(v)):
                if not ok:
                    incidents.append(_make_issue(
                        i, ref, "amount_non_numeric", COL_AMOUNT, v,
                        "Montant non convertible en nombre.",
                    ))
                elif num is not None and num < 0:
                    incidents.append(_make_issue(
                        i, ref, "amount_negative", COL_AMOUNT, v,
                        f"Montant négatif ({num}).",
                    ))

        # ---- Devise étrangère orpheline ---------------------------------
        if COL_FOREIGN_AMOUNT in cols and COL_FOREIGN_TYPE in cols:
            fa = getattr(row, COL_FOREIGN_AMOUNT)
            ft = getattr(row, COL_FOREIGN_TYPE)
            fa_present = fa and not (isinstance(fa, float) and pd.isna(fa))
            ft_present = ft and not (isinstance(ft, float) and pd.isna(ft))
            if fa_present and not ft_present:
                incidents.append(_make_issue(
                    i, ref, "currency_orphan", COL_FOREIGN_AMOUNT, fa,
                    "Montant en devise étrangère sans type de devise.",
                ))
            elif ft_present and not fa_present:
                incidents.append(_make_issue(
                    i, ref, "currency_orphan", COL_FOREIGN_TYPE, ft,
                    "Type de devise étrangère sans montant.",
                ))

    return incidents


def main() -> int:
    ensure_dirs()
    if not RAW_CSV.exists():
        log(f"ERREUR : {RAW_CSV} introuvable.")
        return 1

    all_issues: list[dict] = []
    base_idx = 0
    log(f"Détection des incohérences (chunksize={CHUNK_SIZE:,})")
    for chunk in iter_csv_chunks(RAW_CSV):
        all_issues.extend(detect_in_chunk(chunk, base_idx))
        base_idx += len(chunk)

    report = pd.DataFrame(all_issues)
    if not report.empty:
        # Tri pour rendre le rapport lisible et stable.
        report = report.sort_values(
            ["type_incident", "ligne_index"], kind="stable"
        ).reset_index(drop=True)

    report.to_csv(QUALITY_ISSUES_CSV, index=False, encoding=CSV_ENCODING)
    log(f"CSV écrit : {QUALITY_ISSUES_CSV}  ({len(report):,} incidents)")

    # Synthèse Markdown : nombre d'incidents par type.
    if report.empty:
        body = "_Aucune incohérence détectée._"
    else:
        counts = (
            report.groupby("type_incident")
            .size()
            .reset_index(name="n_lignes")
            .sort_values("n_lignes", ascending=False)
        )
        body = (
            "### Incidents par type\n\n"
            + df_to_markdown(counts, max_rows=50)
            + "\n\n### Échantillon (15 lignes)\n\n"
            + df_to_markdown(report.head(15), max_rows=15)
            + f"\n\n_Rapport complet : `{QUALITY_ISSUES_CSV.name}`_"
        )
    write_markdown_section(
        EDA_REPORT_MD,
        title="Incohérences détectées (par ligne)",
        body=body,
        append=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
