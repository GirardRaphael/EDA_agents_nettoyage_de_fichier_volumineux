"""
Module utilitaire partagé par tous les scripts du pipeline EDA.

Contient :
  - Constantes de chemins (raw, processed, reports) et taille de chunk.
  - normalize_text() : normalisation robuste de chaînes de caractères.
  - iter_csv_chunks() : itérateur pandas chunké, encodage UTF-8 forcé.
  - write_markdown_section() : helper d'écriture/append de section .md.
  - log() : log console avec horodatage cohérent entre scripts.

Le fait de centraliser ces helpers garantit que tous les scripts
parlent le même langage (mêmes règles de nettoyage, mêmes chemins).
"""

from __future__ import annotations

import re
import sys
import unicodedata
from datetime import datetime
from pathlib import Path
from typing import Iterable, Iterator

import pandas as pd
from unidecode import unidecode


# ---------------------------------------------------------------------------
# Sentinelles et constantes qualité (Niveau 3)
# ---------------------------------------------------------------------------
# Valeurs utilisées quand on doit "remplir" une cellule sans information.
# Choisies pour être ininterprétables comme une vraie donnée et donc
# détectables dans les analyses aval.
SENTINEL_UNKNOWN_CAT: str = "INCONNU"        # catégorielles (recipient_type, etc.)
SENTINEL_UNKNOWN_NAICS: str = "999999"       # NAICS "non classifié"
QUALITY_FLAGS_COL: str = "quality_flags"     # nom de la colonne ajoutée en sortie


# ---------------------------------------------------------------------------
# Chemins du projet (racine = parent du dossier src/)
# ---------------------------------------------------------------------------
PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent
DATA_RAW: Path = PROJECT_ROOT / "data" / "raw"
DATA_PROCESSED: Path = PROJECT_ROOT / "data" / "processed"
REPORTS: Path = PROJECT_ROOT / "reports"

# Fichiers canoniques manipulés par le pipeline
RAW_CSV: Path = DATA_RAW / "fichier_original.csv"
CLEANED_CSV: Path = DATA_PROCESSED / "fichier_nettoye.csv"

# Rapports
EDA_REPORT_MD: Path = REPORTS / "eda_report.md"
MISSING_REPORT_CSV: Path = REPORTS / "missing_values_report.csv"
DUPLICATES_REPORT_CSV: Path = REPORTS / "duplicates_report.csv"
VARIANTS_REPORT_CSV: Path = REPORTS / "organization_variants_report.csv"
CLEANING_MAPPING_CSV: Path = REPORTS / "cleaning_mapping.csv"
CLEANING_DECISIONS_MD: Path = REPORTS / "cleaning_decisions.md"


# ---------------------------------------------------------------------------
# Constantes de traitement
# ---------------------------------------------------------------------------
# Taille des chunks pour la lecture CSV. 100 000 lignes ≈ ~50-150 Mo en RAM
# selon la largeur du fichier, ce qui reste raisonnable sur un poste standard.
CHUNK_SIZE: int = 100_000

# Encodage forcé pour I/O CSV. utf-8-sig accepte un BOM en entrée et écrit
# sans BOM en sortie, ce qui évite des surprises avec Excel et les outils Unix.
CSV_ENCODING: str = "utf-8-sig"

# Nom standard de la colonne contenant les noms d'organismes. Les scripts
# d'analyse essaient cette colonne par défaut puis tombent en repli sur les
# colonnes contenant "organi" si elle n'existe pas (cas Excel francophone).
DEFAULT_ORG_COLUMN_CANDIDATES: tuple[str, ...] = (
    "Nom du bénéficiaire",
    "Nom de l'organisme",
    "Bénéficiaire",
    "Organisme",
)


# ---------------------------------------------------------------------------
# Logging minimaliste mais cohérent
# ---------------------------------------------------------------------------
def log(msg: str) -> None:
    """Affiche un message horodaté sur stderr (n'interfère pas avec les pipes)."""
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", file=sys.stderr, flush=True)


# ---------------------------------------------------------------------------
# Normalisation texte (clé du regroupement d'organismes)
# ---------------------------------------------------------------------------
# Caractères à supprimer après suppression des accents : ponctuation et
# caractères spéciaux qui n'apportent pas d'information sémantique pour le
# regroupement (ex. "U.Q.A.M." → "uqam").
_NON_ALNUM_RE = re.compile(r"[^a-z0-9\s]")
_MULTISPACE_RE = re.compile(r"\s+")


def normalize_text(value: object) -> str:
    """Normalise une chaîne pour comparaison/regroupement.

    Étapes :
      1. None/NaN → chaîne vide.
      2. Conversion en str + strip.
      3. Suppression des accents (unidecode) — gère é→e, à→a, ç→c, etc.
      4. Mise en minuscules.
      5. Suppression de la ponctuation et caractères spéciaux.
      6. Effondrement des espaces multiples.

    Conçue pour faire converger des variantes orthographiques comme :
        "UQAM" / "U.Q.A.M." / "Université du Québec à Montréal "
    vers une forme comparable.
    """
    if value is None:
        return ""
    if isinstance(value, float) and pd.isna(value):
        return ""

    s = str(value).strip()
    if not s:
        return ""

    # unidecode gère les caractères Unicode exotiques (œ, æ, …) mieux que NFKD.
    s = unidecode(s)
    s = s.lower()
    s = _NON_ALNUM_RE.sub(" ", s)
    s = _MULTISPACE_RE.sub(" ", s).strip()
    return s


def light_clean_text(value: object) -> str:
    """Nettoyage léger préservant la casse d'origine (pour valeur affichée).

    Utilisé dans 06_clean_file pour produire des valeurs lisibles dans le
    fichier nettoyé : on enlève les espaces parasites et on normalise la
    casse (Title Case) sans tuer les accents.
    """
    if value is None:
        return ""
    if isinstance(value, float) and pd.isna(value):
        return ""
    s = str(value).strip()
    s = _MULTISPACE_RE.sub(" ", s)
    return s


# ---------------------------------------------------------------------------
# Itération chunked sur CSV
# ---------------------------------------------------------------------------
def iter_csv_chunks(
    path: Path,
    chunksize: int = CHUNK_SIZE,
    usecols: Iterable[str] | None = None,
    dtype: dict | None = None,
) -> Iterator[pd.DataFrame]:
    """Itère sur un CSV par morceaux pour ne jamais saturer la RAM.

    Centralise le chargement pour que tous les scripts utilisent la même
    configuration (encodage, séparateur auto, dtype string par défaut).

    Args:
        path : chemin du CSV à lire.
        chunksize : nombre de lignes par chunk (par défaut CHUNK_SIZE).
        usecols : sous-ensemble de colonnes à charger (économise la RAM
            quand on n'a besoin que de quelques colonnes).
        dtype : dict colonne→dtype. Par défaut, tout est lu en string pour
            éviter les conversions implicites destructrices (ex. codes
            postaux qui perdent leur zéro initial en int).
    """
    if not path.exists():
        raise FileNotFoundError(
            f"Fichier introuvable : {path}\n"
            f"As-tu d'abord exécuté 00_convert_xlsx_to_csv.py ?"
        )

    # dtype=str par défaut : la conversion typée est laissée aux scripts
    # qui en ont besoin (montants → float dans 07_final_summary par ex.).
    effective_dtype = dtype if dtype is not None else str

    reader = pd.read_csv(
        path,
        sep=None,           # détection automatique du séparateur
        engine="python",    # nécessaire quand sep=None
        chunksize=chunksize,
        encoding=CSV_ENCODING,
        dtype=effective_dtype,
        usecols=list(usecols) if usecols else None,
        on_bad_lines="warn",
        keep_default_na=True,
    )
    return reader


def detect_org_column(columns: Iterable[str]) -> str | None:
    """Retrouve la colonne 'organisme/bénéficiaire' parmi des colonnes données.

    Essaie d'abord les noms exacts connus, puis tombe en repli sur toute
    colonne contenant 'organ' ou 'benefici' (insensible aux accents).
    Retourne None si rien n'est trouvé.
    """
    cols = list(columns)
    for candidate in DEFAULT_ORG_COLUMN_CANDIDATES:
        if candidate in cols:
            return candidate

    normalized = {c: normalize_text(c) for c in cols}
    for original, norm in normalized.items():
        if "organ" in norm or "benefici" in norm:
            return original
    return None


# ---------------------------------------------------------------------------
# Écriture de rapports Markdown
# ---------------------------------------------------------------------------
def ensure_dirs() -> None:
    """Crée les dossiers du projet s'ils n'existent pas déjà."""
    for p in (DATA_RAW, DATA_PROCESSED, REPORTS):
        p.mkdir(parents=True, exist_ok=True)


def write_markdown_section(
    path: Path,
    title: str,
    body: str,
    *,
    append: bool = True,
) -> None:
    """Écrit (ou ajoute) une section dans un fichier Markdown.

    Si append=True et que le fichier existe, la section est concaténée à la
    fin. Sinon le fichier est créé/écrasé avec l'en-tête + cette section.

    Le titre est préfixé d'un horodatage pour que les exécutions successives
    soient traçables dans le rapport.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    section = f"\n\n## {title}\n\n_Généré le {ts}_\n\n{body}\n"

    mode = "a" if append and path.exists() else "w"
    with path.open(mode, encoding="utf-8") as f:
        if mode == "w":
            f.write(f"# Rapport EDA — {path.stem}\n")
        f.write(section)


def df_to_markdown(df: pd.DataFrame, max_rows: int = 50) -> str:
    """Convertit un DataFrame en table Markdown lisible.

    Tronque à max_rows pour éviter des rapports illisibles. Utilise
    to_markdown() de pandas (nécessite tabulate, mais on évite la dépendance
    en repliant à la main si absent).
    """
    if len(df) > max_rows:
        df = df.head(max_rows).copy()
        truncated_note = f"\n\n_(Tronqué aux {max_rows} premières lignes)_"
    else:
        truncated_note = ""

    try:
        return df.to_markdown(index=False) + truncated_note
    except ImportError:
        # Repli manuel si tabulate n'est pas installé.
        headers = "| " + " | ".join(map(str, df.columns)) + " |"
        sep = "| " + " | ".join("---" for _ in df.columns) + " |"
        rows = [
            "| " + " | ".join("" if pd.isna(v) else str(v) for v in row) + " |"
            for row in df.itertuples(index=False, name=None)
        ]
        return "\n".join([headers, sep, *rows]) + truncated_note


# ---------------------------------------------------------------------------
# Lookup géographie Canada (Niveau 2 — imputation déductive)
# ---------------------------------------------------------------------------
# Première lettre du Forward Sortation Area (FSA) du code postal → province.
# Réf : Postes Canada — Postal Code OM. Une lettre peut couvrir plusieurs
# territoires (ex. X = NT + NU) ; on prend alors la majoritaire et on flag.
PROVINCE_FROM_FSA: dict[str, str] = {
    "A": "NL",
    "B": "NS",
    "C": "PE",
    "E": "NB",
    "G": "QC",
    "H": "QC",
    "J": "QC",
    "K": "ON",
    "L": "ON",
    "M": "ON",
    "N": "ON",
    "P": "ON",
    "R": "MB",
    "S": "SK",
    "T": "AB",
    "V": "BC",
    "X": "NT",   # ambigu NT/NU — flag posé par appelant si besoin
    "Y": "YT",
}

CANADIAN_PROVINCES: set[str] = {
    "AB", "BC", "MB", "NB", "NL", "NS", "NT", "NU",
    "ON", "PE", "QC", "SK", "YT",
}

# Vocabulaires fermés observés dans le fichier source (1ère colonne du couple
# code/libellé). Étendre si nouveaux codes détectés dans le rapport L4.
VALID_AGREEMENT_TYPES: set[str] = {"C", "G", "O"}
VALID_RECIPIENT_TYPES: set[str] = {
    "F", "N", "A", "I", "P", "S", "G", "O",  # liste prudente, à affiner
}


# ---------------------------------------------------------------------------
# Normalisations qualité (Niveau 1 — déterministes, sans perte)
# ---------------------------------------------------------------------------

# Code postal canadien : 6 caractères, alternance lettre/chiffre (A1A 1A1).
_POSTAL_RE = re.compile(r"^([A-Z]\d[A-Z])\s*(\d[A-Z]\d)$")


def normalize_postal_code(value: object) -> tuple[str | None, bool]:
    """Normalise un code postal canadien.

    Retourne (valeur_normalisée, est_valide) :
      - "K6A 0B6" pour les codes valides (format A1A 1A1 avec une espace).
      - (None, False) pour NA / chaîne vide.
      - (valeur_strip_upper, False) pour les codes invalides → l'appelant
        décide de poser un flag L4 et de garder la valeur originale.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None, False
    s = str(value).strip().upper().replace("-", "").replace(".", "")
    if not s:
        return None, False
    # Supprime les espaces internes avant de re-matcher : "K6A  0B6" → "K6A0B6".
    compact = re.sub(r"\s+", "", s)
    m = _POSTAL_RE.match(compact)
    if not m:
        return s, False
    return f"{m.group(1)} {m.group(2)}", True


# Formats de date que pd.to_datetime gère nativement. On filtre juste les
# valeurs aberrantes ensuite via une plage plausible.
_DATE_MIN = pd.Timestamp("1990-01-01")
_DATE_MAX = pd.Timestamp("2030-12-31")


def normalize_date(value: object) -> tuple[str | None, bool]:
    """Normalise une date en ISO `YYYY-MM-DD`.

    Retourne (iso_string | None, est_parsable).
    Une date hors plage [1990, 2030] est marquée non parsable (probable
    erreur de saisie) mais sa string d'origine n'est pas perdue —
    l'appelant peut la conserver et poser un flag L4.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None, False
    s = str(value).strip()
    if not s:
        return None, False
    try:
        ts = pd.to_datetime(s, errors="raise")
    except (ValueError, TypeError):
        return None, False
    if pd.isna(ts):
        return None, False
    if ts < _DATE_MIN or ts > _DATE_MAX:
        # Format reconnu mais date suspecte : on renvoie quand même
        # l'ISO pour traçabilité, et est_parsable=False pour signaler.
        return ts.strftime("%Y-%m-%d"), False
    return ts.strftime("%Y-%m-%d"), True


# Acceptable amount string : digits, dot, comma, optional minus.
# On strip les symboles monétaires usuels avant conversion.
_AMOUNT_STRIP_RE = re.compile(r"[\s$€£¥]")


def normalize_amount(value: object) -> tuple[float | None, bool]:
    """Convertit une chaîne de montant en float.

    Gère séparateurs FR (espace + virgule) et EN (virgule + point) :
        "1 234,56" → 1234.56
        "1,234.56" → 1234.56
        "$5,000"   → 5000.0
    Retourne (float | None, est_numerique).
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None, False
    s = str(value).strip()
    if not s:
        return None, False
    s = _AMOUNT_STRIP_RE.sub("", s)
    # Détection du séparateur décimal : la dernière occurrence de , ou .
    # est le séparateur décimal ; toutes les autres sont des milliers.
    last_comma = s.rfind(",")
    last_dot = s.rfind(".")
    if last_comma > last_dot:
        # virgule décimale (style FR)
        s = s.replace(".", "").replace(",", ".")
    else:
        # point décimal (style EN) — on enlève les virgules milliers
        s = s.replace(",", "")
    try:
        return float(s), True
    except ValueError:
        return None, False


# Business Number canadien : 9 chiffres (parfois suivi de codes programme).
_BN_DIGITS_RE = re.compile(r"\d+")


def normalize_bn(value: object) -> tuple[str | None, bool]:
    """Extrait les 9 premiers chiffres d'un Business Number.

    Retourne (bn_9_chiffres | None, est_format_valide). Les chiffres
    en surplus (codes programme RC, RT, etc.) sont ignorés.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None, False
    s = str(value).strip()
    if not s:
        return None, False
    digits = "".join(_BN_DIGITS_RE.findall(s))
    if len(digits) < 9:
        return digits or None, False
    return digits[:9], True


def normalize_naics(value: object) -> tuple[str | None, bool]:
    """Pad un code NAICS à 6 chiffres par left-fill avec 0.

    Retourne (code_6_digits | None, est_valide_format). On accepte 2 à 6
    chiffres en entrée. Le code 6 chiffres permet de dériver les niveaux
    parents par troncature (NAICS-2 = secteur, NAICS-3 = sous-secteur).
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None, False
    s = str(value).strip().split(".")[0]  # supprime ".0" Excel artifact
    if not s.isdigit():
        return s or None, False
    if not (2 <= len(s) <= 6):
        return s, False
    return s.zfill(6), True


# ---------------------------------------------------------------------------
# Quality flags (audit trail compact)
# ---------------------------------------------------------------------------
def add_quality_flag(existing: str | None, flag: str) -> str:
    """Append un flag à la colonne `quality_flags` pipe-séparée.

    `existing` peut être None ou une chaîne `"flag_a|flag_b"`. Le résultat
    est dédupliqué (même flag ne s'ajoute pas deux fois) et trié pour
    rendre le contenu déterministe et grep-able.
    """
    if not existing or (isinstance(existing, float) and pd.isna(existing)):
        return flag
    flags = set(str(existing).split("|"))
    flags.add(flag)
    flags.discard("")
    return "|".join(sorted(flags))


# ---------------------------------------------------------------------------
# Chemins des nouveaux rapports qualité
# ---------------------------------------------------------------------------
QUALITY_ISSUES_CSV: Path = REPORTS / "quality_issues_report.csv"
BN_INFERENCE_CSV: Path = REPORTS / "bn_inference.csv"
RECIPIENT_TYPE_INFERENCE_CSV: Path = REPORTS / "recipient_type_inference.csv"
PROVINCE_INFERENCE_CSV: Path = REPORTS / "province_inference.csv"
TRANSLATION_MEMORY_CSV: Path = REPORTS / "translation_memory.csv"
