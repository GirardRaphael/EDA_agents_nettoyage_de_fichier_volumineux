"""
06_clean_file.py
----------------

Application effective du nettoyage en streaming.

Transformations appliquées chunk par chunk :
  - Strip de toutes les colonnes texte (effondre aussi les espaces multiples).
  - Application du mapping variante→canonique sur la colonne organisme,
    en respectant la colonne `valider` du fichier de mapping.
  - Déduplication exacte : on conserve un set de hashes vus depuis le début
    du fichier et on saute les lignes dont le hash est déjà connu.

Le tout RAM-constant : le seul état conservé est
  - le mapping (quelques milliers de lignes max),
  - un set de hashes SHA-1 (40 octets × nb_lignes_uniques).

Sorties :
  - data/processed/fichier_nettoye.csv
  - section "Application du nettoyage" ajoutée à reports/cleaning_decisions.md
"""

from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import pandas as pd
from tqdm import tqdm

sys.path.insert(0, str(Path(__file__).resolve().parent))
from utils import (  # noqa: E402
    RAW_CSV,
    CLEANED_CSV,
    CLEANING_MAPPING_CSV,
    CLEANING_DECISIONS_MD,
    CHUNK_SIZE,
    CSV_ENCODING,
    iter_csv_chunks,
    normalize_text,
    light_clean_text,
    detect_org_column,
    write_markdown_section,
    ensure_dirs,
    log,
)


def load_mapping(path: Path) -> dict[str, str]:
    """Charge le mapping {variante: canonique} en ne gardant que `valider==1`."""
    if not path.exists():
        log(
            f"AVERTISSEMENT : {path} introuvable. "
            "Le nettoyage continuera SANS remplacement d'organisme."
        )
        return {}

    df = pd.read_csv(path, encoding=CSV_ENCODING, dtype=str)
    if df.empty:
        return {}

    # `valider` peut être absent si l'utilisateur a édité le fichier ; on
    # considère alors toutes les lignes comme validées (comportement permissif).
    if "valider" in df.columns:
        df = df[df["valider"].astype(str).str.strip().eq("1")]

    df = df.dropna(subset=["variante", "canonique"])
    mapping = dict(zip(df["variante"].astype(str), df["canonique"].astype(str)))
    return mapping


def hash_row(values) -> str:
    """Même fonction de hash que 03_detect_duplicates : cohérence indispensable."""
    payload = "||".join(normalize_text(v) for v in values)
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()


def clean_chunk(
    chunk: pd.DataFrame,
    org_col: str | None,
    mapping: dict[str, str],
    seen_hashes: set[str],
) -> tuple[pd.DataFrame, int, int]:
    """Applique les transformations à un chunk.

    Retourne (chunk_nettoyé, n_dupes_supprimés, n_orgs_renommés).
    """
    # 1. Nettoyage léger de toutes les colonnes (strip, espaces multiples).
    #    light_clean_text préserve les accents/casse pour la lisibilité.
    for col in chunk.columns:
        chunk[col] = chunk[col].map(light_clean_text)

    # 2. Remplacement des variantes d'organismes.
    n_renamed = 0
    if org_col and mapping:
        original = chunk[org_col]
        replaced = original.map(lambda v: mapping.get(v, v))
        n_renamed = int((original != replaced).sum())
        chunk[org_col] = replaced

    # 3. Déduplication exacte cross-chunk via set de hashes.
    keep_mask = []
    n_dupes = 0
    for row in chunk.itertuples(index=False, name=None):
        h = hash_row(row)
        if h in seen_hashes:
            keep_mask.append(False)
            n_dupes += 1
        else:
            seen_hashes.add(h)
            keep_mask.append(True)
    chunk = chunk.loc[keep_mask].reset_index(drop=True)

    return chunk, n_dupes, n_renamed


def main() -> int:
    ensure_dirs()
    if not RAW_CSV.exists():
        log(f"ERREUR : {RAW_CSV} introuvable.")
        return 1

    mapping = load_mapping(CLEANING_MAPPING_CSV)
    log(f"Mapping chargé : {len(mapping):,} correspondances actives.")

    # Détecte la colonne organisme depuis le premier chunk (sans re-streamer).
    first_chunk = next(iter_csv_chunks(RAW_CSV))
    org_col = detect_org_column(first_chunk.columns)
    log(f"Colonne organisme cible : {org_col!r}")

    seen_hashes: set[str] = set()
    total_in = 0
    total_out = 0
    total_renamed = 0
    total_dupes = 0
    header_written = False

    # On écrase le fichier de sortie : un nettoyage = un fichier propre.
    with CLEANED_CSV.open("w", encoding=CSV_ENCODING, newline="") as out:
        for chunk in tqdm(
            iter_csv_chunks(RAW_CSV),
            desc="Nettoyage",
            unit=" chunk",
        ):
            total_in += len(chunk)
            cleaned, n_dupes, n_renamed = clean_chunk(
                chunk, org_col, mapping, seen_hashes
            )
            total_dupes += n_dupes
            total_renamed += n_renamed
            total_out += len(cleaned)

            cleaned.to_csv(
                out,
                index=False,
                header=not header_written,
                encoding=CSV_ENCODING,
                lineterminator="\n",
            )
            header_written = True

    log(
        f"Terminé. Entrée : {total_in:,} | "
        f"Sortie : {total_out:,} | "
        f"Doublons supprimés : {total_dupes:,} | "
        f"Organismes renommés : {total_renamed:,}"
    )
    log(f"Fichier propre : {CLEANED_CSV}")

    body = (
        f"- **Source** : `{RAW_CSV.name}`\n"
        f"- **Sortie** : `{CLEANED_CSV.name}`\n"
        f"- **Mapping appliqué** : {len(mapping):,} correspondances\n"
        f"- **Lignes en entrée** : {total_in:,}\n"
        f"- **Lignes en sortie** : {total_out:,}\n"
        f"- **Doublons exacts supprimés** : {total_dupes:,}\n"
        f"- **Valeurs d'organisme renommées** : {total_renamed:,}\n"
        f"- **Colonne organisme** : `{org_col}`\n"
    )
    write_markdown_section(
        CLEANING_DECISIONS_MD,
        title="Application du nettoyage",
        body=body,
        append=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
