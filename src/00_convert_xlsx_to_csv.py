"""
00_convert_xlsx_to_csv.py
-------------------------

Convertit le fichier source .xlsx en CSV UTF-8 une seule fois.

Pourquoi ce script existe :
  pandas.read_excel() doit charger TOUT le fichier en RAM avant de
  retourner la première ligne — impossible pour un xlsx de plusieurs Go.
  À l'inverse, openpyxl en mode read_only=True streame les lignes une à
  une et reste à RAM constante.

  Une fois ce CSV produit, tout le pipeline (scripts 01 → 07) peut le lire
  par chunks via pandas, donc à RAM constante également.

Usage :
    python src/00_convert_xlsx_to_csv.py "C:/chemin/vers/fichier.xlsx"

    Si aucun argument n'est fourni, on cherche un .xlsx dans data/raw/.

Sortie :
    data/raw/fichier_original.csv
"""

from __future__ import annotations

import csv
import sys
from pathlib import Path

from openpyxl import load_workbook
from tqdm import tqdm

# Permet d'importer src.utils quand le script est lancé en standalone.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from utils import RAW_CSV, DATA_RAW, CSV_ENCODING, ensure_dirs, log  # noqa: E402


def resolve_source_xlsx(arg: str | None) -> Path:
    """Détermine le fichier xlsx à convertir.

    Priorité :
      1. Argument CLI explicite.
      2. Premier .xlsx trouvé dans data/raw/.
    """
    if arg:
        p = Path(arg).expanduser().resolve()
        if not p.exists():
            raise FileNotFoundError(f"Fichier source introuvable : {p}")
        return p

    candidates = sorted(DATA_RAW.glob("*.xlsx"))
    if not candidates:
        raise FileNotFoundError(
            "Aucun .xlsx fourni en argument et aucun trouvé dans data/raw/.\n"
            "Usage : python src/00_convert_xlsx_to_csv.py <chemin/fichier.xlsx>"
        )
    return candidates[0]


def convert(xlsx_path: Path, csv_path: Path) -> tuple[int, int]:
    """Streame le xlsx vers un CSV. Retourne (n_lignes_données, n_colonnes).

    Implémentation :
      - load_workbook(read_only=True) ne charge pas tout en RAM.
      - On itère via iter_rows(values_only=True) qui yield des tuples Python.
      - L'écriture CSV se fait via csv.writer (plus rapide que pandas pour
        un simple passthrough sans transformation).
    """
    log(f"Ouverture du fichier source : {xlsx_path.name}")
    # read_only=True : streaming. data_only=True : on prend les valeurs
    # évaluées des formules au lieu des formules elles-mêmes.
    wb = load_workbook(filename=xlsx_path, read_only=True, data_only=True)
    ws = wb.active
    log(f"Feuille active : {ws.title!r}")

    csv_path.parent.mkdir(parents=True, exist_ok=True)

    n_rows = 0
    n_cols = 0
    with csv_path.open("w", encoding=CSV_ENCODING, newline="") as f:
        writer = csv.writer(f, quoting=csv.QUOTE_MINIMAL)

        # tqdm sans total exact : openpyxl ne donne pas ws.max_row en mode
        # read_only de manière fiable, on affiche donc juste un compteur.
        iterator = ws.iter_rows(values_only=True)

        # Première ligne = en-tête. On la consomme à part pour pouvoir
        # déterminer le nombre de colonnes et écrire un en-tête propre.
        try:
            header = next(iterator)
        except StopIteration:
            wb.close()
            raise ValueError("Le fichier Excel semble vide (aucune ligne).")

        n_cols = len(header)
        # Remplace les None d'en-tête par des noms génériques pour éviter
        # qu'une colonne anonyme n'écrase une autre via le séparateur.
        clean_header = [
            (str(h) if h is not None else f"col_{i}") for i, h in enumerate(header)
        ]
        writer.writerow(clean_header)

        for row in tqdm(iterator, desc="Conversion xlsx→csv", unit=" lignes"):
            # On ne saute pas les lignes 'vides' pour conserver l'intégrité
            # du fichier source ; le nettoyage est fait par les étapes 02+.
            writer.writerow(["" if v is None else v for v in row])
            n_rows += 1

    wb.close()
    return n_rows, n_cols


def main() -> int:
    ensure_dirs()
    arg = sys.argv[1] if len(sys.argv) > 1 else None
    try:
        xlsx_path = resolve_source_xlsx(arg)
    except FileNotFoundError as e:
        log(f"ERREUR : {e}")
        return 1

    log(f"Sortie CSV : {RAW_CSV}")
    n_rows, n_cols = convert(xlsx_path, RAW_CSV)
    log(f"Terminé : {n_rows:,} lignes × {n_cols} colonnes écrites.")
    log(f"Fichier produit : {RAW_CSV}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
