"""
10_apply_quality_fixes.py
-------------------------

Applique la couche qualité par colonne sur le CSV nettoyé.

Pipeline en streaming :

  L1 (déterministe) — toujours appliqué :
    - normalize_postal_code  → format A1A 1A1
    - normalize_date         → format ISO YYYY-MM-DD pour start/end/amendment
    - normalize_amount       → float pour agreement_value / foreign_currency_value
    - normalize_bn           → 9 chiffres pour recipient_business_number
    - normalize_naics        → 6 chiffres (zfill)
    - suppression zéro-width sur tous les champs texte

  L2 (imputation) — appliqué seulement si valider=1 dans le mapping :
    - bn_inference            : remplit BN manquant via nom légal
    - recipient_type_inference: remplit type manquant via nom légal
    - province_inference      : remplit province manquante via 1ère lettre postal
    - translation_memory      : remplit FR manquant si EN connu (et inversement)

  L3 (sentinelles) — opt-in via CLI flag :
    --fill-categorical : remplace les NA des colonnes catégorielles par "INCONNU"
    --fill-naics       : remplace les NA NAICS par "999999"

Chaque transformation incrémente la colonne `quality_flags`
(pipe-separated, dédupliquée) — c'est la trace d'audit.

Entrée  : data/processed/fichier_nettoye.csv (sortie de 06)
        OU data/raw/fichier_original.csv si 06 n'a pas été lancé.
Sortie  : data/processed/fichier_nettoye.csv (écrasement).

Le script écrit dans un fichier temporaire puis fait un swap atomique
en fin d'exécution pour ne jamais corrompre la sortie si on plante en
cours de route.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import tempfile
from pathlib import Path

import pandas as pd
from tqdm import tqdm

sys.path.insert(0, str(Path(__file__).resolve().parent))
from utils import (  # noqa: E402
    RAW_CSV,
    CLEANED_CSV,
    BN_INFERENCE_CSV,
    RECIPIENT_TYPE_INFERENCE_CSV,
    PROVINCE_INFERENCE_CSV,
    TRANSLATION_MEMORY_CSV,
    CLEANING_DECISIONS_MD,
    CSV_ENCODING,
    QUALITY_FLAGS_COL,
    SENTINEL_UNKNOWN_CAT,
    SENTINEL_UNKNOWN_NAICS,
    PROVINCE_FROM_FSA,
    iter_csv_chunks,
    normalize_postal_code,
    normalize_date,
    normalize_amount,
    normalize_bn,
    normalize_naics,
    add_quality_flag,
    write_markdown_section,
    ensure_dirs,
    log,
)


# ---------------------------------------------------------------------------
# Colonnes prises en charge — l'absence d'une colonne ne bloque jamais le run.
# ---------------------------------------------------------------------------
COL_LEGAL_NAME_FINAL = "recipient_legal_name_final"
COL_LEGAL_NAME = "recipient_legal_name"
COL_BN = "recipient_business_number"
COL_RECIPIENT_TYPE = "recipient_type"
COL_POSTAL = "recipient_postal_code"
COL_PROVINCE = "recipient_province_clean"
COL_NAICS = "naics_identifier"
COL_AMOUNT = "agreement_value"
COL_FOREIGN_AMOUNT = "foreign_currency_value"

DATE_COLUMNS = ("agreement_start_date", "agreement_end_date", "amendment_date")

# Catégorielles ciblées par --fill-categorical (sentinelle "INCONNU").
CATEGORICAL_FOR_SENTINEL = (
    "recipient_type",
    "recipient_province_clean",
    "recipient_country",
)

# Caractère zéro-largeur observé dans les noms — supprimé partout.
ZERO_WIDTH_CHARS = ("​", "﻿", "‌", "‍")


# ---------------------------------------------------------------------------
# Chargement des mappings L2
# ---------------------------------------------------------------------------
def load_validated_mapping(
    path: Path, key_col: str, value_col: str
) -> dict[str, str]:
    """Charge un CSV d'inférence et ne garde que les lignes valider=1."""
    if not path.exists():
        log(f"  · {path.name} introuvable — saut de cette inférence.")
        return {}
    df = pd.read_csv(path, dtype=str, encoding=CSV_ENCODING)
    if df.empty or key_col not in df.columns or value_col not in df.columns:
        return {}
    if "valider" in df.columns:
        df = df[df["valider"].astype(str).str.strip().eq("1")]
    df = df.dropna(subset=[key_col, value_col])
    return dict(zip(df[key_col], df[value_col]))


def load_translation_memory(path: Path) -> dict[tuple[str, str], dict[str, str]]:
    """Charge la translation memory en {(en_col, fr_col): {en_val: fr_val}}."""
    if not path.exists():
        return {}
    df = pd.read_csv(path, dtype=str, encoding=CSV_ENCODING)
    if df.empty:
        return {}
    if "valider" in df.columns:
        df = df[df["valider"].astype(str).str.strip().eq("1")]
    df = df.dropna(subset=["colonne_en", "colonne_fr", "valeur_en", "valeur_fr_proposee"])
    out: dict[tuple[str, str], dict[str, str]] = {}
    for _, r in df.iterrows():
        pair = (r["colonne_en"], r["colonne_fr"])
        out.setdefault(pair, {})[r["valeur_en"]] = r["valeur_fr_proposee"]
    return out


# ---------------------------------------------------------------------------
# Transformation d'un chunk
# ---------------------------------------------------------------------------
def _strip_zero_width(s: str) -> str:
    for ch in ZERO_WIDTH_CHARS:
        if ch in s:
            s = s.replace(ch, "")
    return s


def transform_chunk(
    chunk: pd.DataFrame,
    bn_map: dict[str, str],
    type_map: dict[str, str],
    prov_map: dict[str, str],
    trans_map: dict[tuple[str, str], dict[str, str]],
    fill_categorical: bool,
    fill_naics: bool,
) -> pd.DataFrame:
    cols = set(chunk.columns)
    # Initialise la colonne de flags (ou la conserve si déjà présente).
    if QUALITY_FLAGS_COL not in cols:
        chunk[QUALITY_FLAGS_COL] = ""

    # ---- L1 : zero-width sur toutes les colonnes texte ------------------
    obj_cols = [c for c in chunk.columns if chunk[c].dtype == object and c != QUALITY_FLAGS_COL]
    for c in obj_cols:
        had_zw = chunk[c].astype(str).str.contains("|".join(ZERO_WIDTH_CHARS), regex=True, na=False)
        if had_zw.any():
            chunk.loc[had_zw, c] = chunk.loc[had_zw, c].astype(str).map(_strip_zero_width)
            chunk.loc[had_zw, QUALITY_FLAGS_COL] = chunk.loc[had_zw, QUALITY_FLAGS_COL].map(
                lambda f: add_quality_flag(f, "zero_width_stripped")
            )

    # ---- L1 : code postal ----------------------------------------------
    if COL_POSTAL in cols:
        new_vals = []
        new_flags = []
        for orig, flags in zip(chunk[COL_POSTAL], chunk[QUALITY_FLAGS_COL]):
            normed, ok = normalize_postal_code(orig)
            if normed is None:
                new_vals.append(orig)
                new_flags.append(flags)
                continue
            if ok and normed != (str(orig).strip() if orig is not None else ""):
                new_vals.append(normed)
                new_flags.append(add_quality_flag(flags, "postal_normalized"))
            elif not ok:
                new_vals.append(orig)
                new_flags.append(add_quality_flag(flags, "postal_invalid"))
            else:
                new_vals.append(normed)
                new_flags.append(flags)
        chunk[COL_POSTAL] = new_vals
        chunk[QUALITY_FLAGS_COL] = new_flags

    # ---- L1 : dates -----------------------------------------------------
    for date_col in DATE_COLUMNS:
        if date_col not in cols:
            continue
        new_vals = []
        new_flags = []
        for orig, flags in zip(chunk[date_col], chunk[QUALITY_FLAGS_COL]):
            iso, ok = normalize_date(orig)
            if iso is None and (orig is None or (isinstance(orig, float) and pd.isna(orig)) or str(orig).strip() == ""):
                new_vals.append(orig)
                new_flags.append(flags)
                continue
            if iso is None:
                new_vals.append(orig)
                new_flags.append(add_quality_flag(flags, "date_unparsable"))
            elif not ok:
                new_vals.append(iso)
                new_flags.append(add_quality_flag(flags, "date_out_of_range"))
            else:
                new_vals.append(iso)
                if str(orig).strip() != iso:
                    new_flags.append(add_quality_flag(flags, "date_iso"))
                else:
                    new_flags.append(flags)
        chunk[date_col] = new_vals
        chunk[QUALITY_FLAGS_COL] = new_flags

    # ---- L1 : montants --------------------------------------------------
    for amount_col in (COL_AMOUNT, COL_FOREIGN_AMOUNT):
        if amount_col not in cols:
            continue
        new_vals = []
        new_flags = []
        for orig, flags in zip(chunk[amount_col], chunk[QUALITY_FLAGS_COL]):
            num, ok = normalize_amount(orig)
            if num is None and (orig is None or (isinstance(orig, float) and pd.isna(orig)) or str(orig).strip() == ""):
                new_vals.append(orig)
                new_flags.append(flags)
                continue
            if not ok:
                new_vals.append(orig)
                new_flags.append(add_quality_flag(flags, "amount_non_numeric"))
            else:
                new_vals.append(num)
                f = flags
                if str(orig).strip() != str(num):
                    f = add_quality_flag(f, "amount_coerced")
                if num is not None and num < 0:
                    f = add_quality_flag(f, "amount_negative")
                new_flags.append(f)
        chunk[amount_col] = new_vals
        chunk[QUALITY_FLAGS_COL] = new_flags

    # ---- L1 : BN --------------------------------------------------------
    if COL_BN in cols:
        new_vals = []
        new_flags = []
        for orig, flags in zip(chunk[COL_BN], chunk[QUALITY_FLAGS_COL]):
            bn, ok = normalize_bn(orig)
            if bn is None:
                new_vals.append(orig)
                new_flags.append(flags)
                continue
            new_vals.append(bn)
            if not ok:
                new_flags.append(add_quality_flag(flags, "bn_invalid_format"))
            elif str(orig).strip() != bn:
                new_flags.append(add_quality_flag(flags, "bn_normalized"))
            else:
                new_flags.append(flags)
        chunk[COL_BN] = new_vals
        chunk[QUALITY_FLAGS_COL] = new_flags

    # ---- L1 : NAICS -----------------------------------------------------
    if COL_NAICS in cols:
        new_vals = []
        new_flags = []
        for orig, flags in zip(chunk[COL_NAICS], chunk[QUALITY_FLAGS_COL]):
            code, ok = normalize_naics(orig)
            if code is None:
                new_vals.append(orig)
                new_flags.append(flags)
                continue
            if ok and str(orig).strip() != code:
                new_vals.append(code)
                new_flags.append(add_quality_flag(flags, "naics_padded"))
            elif not ok:
                new_vals.append(orig)
                new_flags.append(add_quality_flag(flags, "naics_invalid"))
            else:
                new_vals.append(code)
                new_flags.append(flags)
        chunk[COL_NAICS] = new_vals
        chunk[QUALITY_FLAGS_COL] = new_flags

    # ---- L2 : BN inference ---------------------------------------------
    if bn_map and COL_BN in cols:
        name_col = (
            COL_LEGAL_NAME_FINAL if COL_LEGAL_NAME_FINAL in cols
            else COL_LEGAL_NAME if COL_LEGAL_NAME in cols else None
        )
        if name_col:
            missing_mask = chunk[COL_BN].isna() | chunk[COL_BN].astype(str).str.strip().eq("")
            for idx in chunk.index[missing_mask]:
                nm = chunk.at[idx, name_col]
                if isinstance(nm, str) and nm.strip() in bn_map:
                    chunk.at[idx, COL_BN] = bn_map[nm.strip()]
                    chunk.at[idx, QUALITY_FLAGS_COL] = add_quality_flag(
                        chunk.at[idx, QUALITY_FLAGS_COL], "bn_inferred"
                    )

    # ---- L2 : recipient_type inference ---------------------------------
    if type_map and COL_RECIPIENT_TYPE in cols:
        name_col = (
            COL_LEGAL_NAME_FINAL if COL_LEGAL_NAME_FINAL in cols
            else COL_LEGAL_NAME if COL_LEGAL_NAME in cols else None
        )
        if name_col:
            missing_mask = chunk[COL_RECIPIENT_TYPE].isna() | chunk[COL_RECIPIENT_TYPE].astype(str).str.strip().eq("")
            for idx in chunk.index[missing_mask]:
                nm = chunk.at[idx, name_col]
                if isinstance(nm, str) and nm.strip() in type_map:
                    chunk.at[idx, COL_RECIPIENT_TYPE] = type_map[nm.strip()]
                    chunk.at[idx, QUALITY_FLAGS_COL] = add_quality_flag(
                        chunk.at[idx, QUALITY_FLAGS_COL], "recipient_type_inferred"
                    )

    # ---- L2 : province inference par FSA -------------------------------
    if prov_map and COL_POSTAL in cols and COL_PROVINCE in cols:
        missing_mask = chunk[COL_PROVINCE].isna() | chunk[COL_PROVINCE].astype(str).str.strip().eq("")
        for idx in chunk.index[missing_mask]:
            postal = chunk.at[idx, COL_POSTAL]
            if isinstance(postal, str) and postal.strip():
                first = postal.strip().upper()[:1]
                if first in prov_map:
                    chunk.at[idx, COL_PROVINCE] = prov_map[first]
                    chunk.at[idx, QUALITY_FLAGS_COL] = add_quality_flag(
                        chunk.at[idx, QUALITY_FLAGS_COL], "province_inferred"
                    )

    # ---- L2 : translation memory ---------------------------------------
    for (en_col, fr_col), pair_map in trans_map.items():
        if en_col not in cols or fr_col not in cols:
            continue
        # FR manquant, EN connu
        miss_fr = (chunk[fr_col].isna() | chunk[fr_col].astype(str).str.strip().eq("")) & \
                  (~chunk[en_col].isna() & ~chunk[en_col].astype(str).str.strip().eq(""))
        for idx in chunk.index[miss_fr]:
            en_v = chunk.at[idx, en_col]
            if isinstance(en_v, str) and en_v.strip() in pair_map:
                chunk.at[idx, fr_col] = pair_map[en_v.strip()]
                chunk.at[idx, QUALITY_FLAGS_COL] = add_quality_flag(
                    chunk.at[idx, QUALITY_FLAGS_COL], "fr_translated"
                )

    # ---- L3 : sentinelles (opt-in) -------------------------------------
    if fill_categorical:
        for col in CATEGORICAL_FOR_SENTINEL:
            if col not in cols:
                continue
            mask = chunk[col].isna() | chunk[col].astype(str).str.strip().eq("")
            if mask.any():
                chunk.loc[mask, col] = SENTINEL_UNKNOWN_CAT
                chunk.loc[mask, QUALITY_FLAGS_COL] = chunk.loc[mask, QUALITY_FLAGS_COL].map(
                    lambda f: add_quality_flag(f, f"sentinel_{col}")
                )

    if fill_naics and COL_NAICS in cols:
        mask = chunk[COL_NAICS].isna() | chunk[COL_NAICS].astype(str).str.strip().eq("")
        if mask.any():
            chunk.loc[mask, COL_NAICS] = SENTINEL_UNKNOWN_NAICS
            chunk.loc[mask, QUALITY_FLAGS_COL] = chunk.loc[mask, QUALITY_FLAGS_COL].map(
                lambda f: add_quality_flag(f, "naics_sentinel")
            )

    return chunk


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------
def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--source",
        choices=("cleaned", "raw"),
        default="cleaned",
        help="Fichier d'entrée : 'cleaned' (sortie de 06) ou 'raw' (saut de 06).",
    )
    p.add_argument(
        "--fill-categorical",
        action="store_true",
        help="Remplit les NA des colonnes catégorielles avec 'INCONNU' (L3).",
    )
    p.add_argument(
        "--fill-naics",
        action="store_true",
        help="Remplit les NA naics_identifier avec '999999' (L3).",
    )
    return p.parse_args()


def main() -> int:
    args = parse_args()
    ensure_dirs()

    source = CLEANED_CSV if args.source == "cleaned" else RAW_CSV
    if not source.exists():
        log(f"ERREUR : {source} introuvable.")
        return 1

    log("Chargement des mappings d'inférence (valider=1 uniquement)…")
    bn_map = load_validated_mapping(
        BN_INFERENCE_CSV, "recipient_legal_name", "recipient_business_number_propose"
    )
    type_map = load_validated_mapping(
        RECIPIENT_TYPE_INFERENCE_CSV, "recipient_legal_name", "recipient_type_propose"
    )
    prov_map_df = load_validated_mapping(
        PROVINCE_INFERENCE_CSV, "fsa_letter", "province_proposee"
    ) if PROVINCE_INFERENCE_CSV.exists() else {}
    prov_map = {k.upper()[:1]: v for k, v in prov_map_df.items()} if prov_map_df else PROVINCE_FROM_FSA
    trans_map = load_translation_memory(TRANSLATION_MEMORY_CSV)
    log(
        f"  · bn={len(bn_map):,}  type={len(type_map):,}  "
        f"province={len(prov_map):,}  translation_pairs={sum(len(v) for v in trans_map.values()):,}"
    )

    # Compteurs pour le rapport final.
    stats: dict[str, int] = {}
    total_in = 0

    # Écriture dans un fichier temporaire puis swap atomique en fin.
    tmp = Path(tempfile.mkstemp(suffix=".csv", prefix="cleaned_tmp_", dir=CLEANED_CSV.parent)[1])
    header_written = False
    log(f"Source : {source}")
    log(f"Sortie temporaire : {tmp.name}")

    with tmp.open("w", encoding=CSV_ENCODING, newline="") as out:
        for chunk in tqdm(iter_csv_chunks(source), desc="Qualité", unit=" chunk"):
            total_in += len(chunk)
            chunk = transform_chunk(
                chunk,
                bn_map, type_map, prov_map, trans_map,
                fill_categorical=args.fill_categorical,
                fill_naics=args.fill_naics,
            )

            # Accumule les compteurs de flags pour le rapport.
            for f in chunk[QUALITY_FLAGS_COL].astype(str).str.split("|").explode():
                if f:
                    stats[f] = stats.get(f, 0) + 1

            chunk.to_csv(
                out,
                index=False,
                header=not header_written,
                encoding=CSV_ENCODING,
                lineterminator="\n",
            )
            header_written = True

    # Swap atomique.
    shutil.move(str(tmp), str(CLEANED_CSV))
    log(f"Fichier final : {CLEANED_CSV}  ({total_in:,} lignes)")

    # Synthèse Markdown.
    if stats:
        body_lines = ["| Flag | Lignes |", "|---|---:|"]
        for flag, n in sorted(stats.items(), key=lambda x: -x[1]):
            body_lines.append(f"| `{flag}` | {n:,} |")
        body = "\n".join(body_lines)
    else:
        body = "_Aucune transformation appliquée._"

    write_markdown_section(
        CLEANING_DECISIONS_MD,
        title="Application des corrections qualité (L1+L2+L3)",
        body=(
            f"- **Source** : `{source.name}`\n"
            f"- **Sortie** : `{CLEANED_CSV.name}`\n"
            f"- **Lignes traitées** : {total_in:,}\n"
            f"- **fill_categorical** : {args.fill_categorical}\n"
            f"- **fill_naics** : {args.fill_naics}\n\n"
            "### Décompte des flags `quality_flags`\n\n" + body
        ),
        append=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
