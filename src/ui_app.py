"""
ui_app.py — UI Streamlit du pipeline big-File-EDA
--------------------------------------------------

Lancer :
    streamlit run src/ui_app.py

L'UI guide l'utilisateur à travers les 7 étapes du pipeline avec :
  - Upload de fichier .xlsx ou .csv (déposé dans data/raw/).
  - Boutons pour lancer chaque étape, avec logs en direct.
  - Visualisation des rapports (tables interactives, graphiques).
  - Édition directe des mappings de propositions (organismes, BN, type,
    province, traductions) via st.data_editor — l'utilisateur valide ou
    rejette chaque ligne.
  - Téléchargement du CSV final.

Design : layout wide, tabs par étape, métriques en cartes, palette sobre.
"""

from __future__ import annotations

import io
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd
import streamlit as st

# Import des constantes du pipeline (sans déclencher l'execution).
SRC_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SRC_DIR))
from utils import (  # noqa: E402
    PROJECT_ROOT,
    DATA_RAW,
    DATA_PROCESSED,
    REPORTS,
    RAW_CSV,
    CLEANED_CSV,
    EDA_REPORT_MD,
    MISSING_REPORT_CSV,
    DUPLICATES_REPORT_CSV,
    VARIANTS_REPORT_CSV,
    CLEANING_MAPPING_CSV,
    CLEANING_DECISIONS_MD,
    QUALITY_ISSUES_CSV,
    BN_INFERENCE_CSV,
    RECIPIENT_TYPE_INFERENCE_CSV,
    PROVINCE_INFERENCE_CSV,
    TRANSLATION_MEMORY_CSV,
    CSV_ENCODING,
    ensure_dirs,
)


# ---------------------------------------------------------------------------
# Configuration de la page (doit être appelée en tout premier)
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="big-File-EDA · Nettoyage de données",
    page_icon="🧹",
    layout="wide",
    initial_sidebar_state="expanded",
)


# ---------------------------------------------------------------------------
# Style CSS — habillage minimaliste, sombre adaptatif, cartes pour métriques
# ---------------------------------------------------------------------------
CUSTOM_CSS = """
<style>
:root {
  --accent: #6366f1;
  --accent-soft: #818cf8;
  --bg-card: rgba(99, 102, 241, 0.06);
  --border-soft: rgba(99, 102, 241, 0.18);
}

/* Hero header */
.hero {
  background: linear-gradient(135deg, #6366f1 0%, #8b5cf6 50%, #ec4899 100%);
  padding: 1.8rem 2rem;
  border-radius: 18px;
  color: white;
  margin-bottom: 1.4rem;
  box-shadow: 0 12px 30px rgba(99,102,241,0.22);
}
.hero h1 { color: white !important; margin: 0; font-weight: 700; }
.hero p { color: rgba(255,255,255,0.92); margin: 0.4rem 0 0 0; font-size: 1.02rem; }

/* Step cards */
.step-card {
  background: var(--bg-card);
  border: 1px solid var(--border-soft);
  border-radius: 14px;
  padding: 1.1rem 1.3rem;
  margin-bottom: 1rem;
}
.step-card h3 { margin-top: 0; }

/* Metric chips */
.metric-row { display: flex; gap: 0.8rem; flex-wrap: wrap; margin-bottom: 0.4rem; }
.metric-chip {
  background: var(--bg-card);
  border: 1px solid var(--border-soft);
  border-radius: 10px;
  padding: 0.6rem 0.9rem;
  min-width: 130px;
}
.metric-chip .label { font-size: 0.78rem; opacity: 0.65; text-transform: uppercase; letter-spacing: 0.5px; }
.metric-chip .value { font-size: 1.4rem; font-weight: 700; color: var(--accent); }

/* Buttons */
.stButton > button {
  background: linear-gradient(135deg, #6366f1, #8b5cf6);
  color: white;
  border: 0;
  border-radius: 10px;
  font-weight: 600;
  padding: 0.5rem 1.1rem;
  transition: transform 0.12s ease, box-shadow 0.12s ease;
}
.stButton > button:hover {
  transform: translateY(-1px);
  box-shadow: 0 6px 18px rgba(99,102,241,0.35);
}

/* Tabs */
.stTabs [data-baseweb="tab-list"] { gap: 0.4rem; }
.stTabs [data-baseweb="tab"] {
  background: var(--bg-card);
  border-radius: 10px 10px 0 0;
  padding: 0.6rem 1rem;
  border: 1px solid transparent;
}
.stTabs [aria-selected="true"] {
  background: linear-gradient(135deg, #6366f1, #8b5cf6);
  color: white !important;
}
</style>
"""
st.markdown(CUSTOM_CSS, unsafe_allow_html=True)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def run_script(script_name: str, extra_args: list[str] | None = None) -> tuple[int, str]:
    """Exécute un script du pipeline et capture stdout/stderr en direct.

    Retourne (returncode, combined_output).
    """
    cmd = [sys.executable, str(SRC_DIR / script_name)]
    if extra_args:
        cmd.extend(extra_args)
    proc = subprocess.run(
        cmd,
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    combined = (proc.stdout or "") + (proc.stderr or "")
    return proc.returncode, combined


def metric_chips(items: list[tuple[str, str]]) -> None:
    """Affiche une rangée de chips (label, valeur)."""
    html = '<div class="metric-row">'
    for label, value in items:
        html += (
            f'<div class="metric-chip">'
            f'<div class="label">{label}</div>'
            f'<div class="value">{value}</div>'
            f'</div>'
        )
    html += "</div>"
    st.markdown(html, unsafe_allow_html=True)


def file_exists_chip(label: str, path: Path) -> None:
    icon = "✅" if path.exists() else "⏳"
    size = f"{path.stat().st_size / 1024:.0f} Ko" if path.exists() else "—"
    st.markdown(f"- {icon} **{label}** · `{path.name}` · {size}")


def read_csv_safe(path: Path, **kwargs) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    try:
        return pd.read_csv(path, encoding=CSV_ENCODING, **kwargs)
    except Exception as e:
        st.error(f"Impossible de lire {path.name} : {e}")
        return pd.DataFrame()


def save_edited_mapping(path: Path, df: pd.DataFrame, label: str) -> None:
    """Sauve un mapping édité par l'utilisateur dans le CSV correspondant."""
    if df is None or df.empty:
        st.warning(f"Aucune ligne à enregistrer pour {label}.")
        return
    df.to_csv(path, index=False, encoding=CSV_ENCODING)
    st.success(f"💾 {label} enregistré : `{path.name}` ({len(df):,} lignes)")


# ---------------------------------------------------------------------------
# Sidebar — upload + état du pipeline
# ---------------------------------------------------------------------------
ensure_dirs()

with st.sidebar:
    st.markdown("### 📥 1. Fichier source")
    uploaded = st.file_uploader(
        "Dépose un .xlsx ou .csv",
        type=["xlsx", "csv"],
        help="Le fichier est copié dans data/raw/. "
             "Si .xlsx, lance ensuite l'étape 0 pour le convertir en CSV.",
    )
    if uploaded:
        suffix = Path(uploaded.name).suffix.lower()
        if suffix == ".csv":
            # Direct dans data/raw/fichier_original.csv
            target = RAW_CSV
        else:
            target = DATA_RAW / uploaded.name
        target.write_bytes(uploaded.getbuffer())
        st.success(f"📁 Sauvegardé : `{target.name}` ({target.stat().st_size / 1024:.0f} Ko)")

    st.markdown("---")
    st.markdown("### 📊 État")
    file_exists_chip("CSV brut", RAW_CSV)
    file_exists_chip("CSV nettoyé", CLEANED_CSV)
    file_exists_chip("Rapport EDA", EDA_REPORT_MD)

    st.markdown("---")
    st.markdown("### ⚙️ Options")
    st.session_state.setdefault("fill_categorical", False)
    st.session_state.setdefault("fill_naics", False)
    st.session_state.fill_categorical = st.checkbox(
        "Remplir catégorielles manquantes avec 'INCONNU'",
        value=st.session_state.fill_categorical,
        help="Niveau L3 — opt-in. Affecte recipient_type, province, country.",
    )
    st.session_state.fill_naics = st.checkbox(
        "Remplir NAICS manquants avec '999999'",
        value=st.session_state.fill_naics,
        help="Niveau L3 — opt-in.",
    )


# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------
st.markdown(
    """
    <div class="hero">
      <h1>🧹 big-File-EDA</h1>
      <p>Pipeline de nettoyage chunké pour gros fichiers administratifs ·
      détecte, propose, applique — toujours avec validation humaine.</p>
    </div>
    """,
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Onglets — un par étape
# ---------------------------------------------------------------------------
tabs = st.tabs([
    "🏠 Vue d'ensemble",
    "0️⃣ Conversion",
    "1️⃣ Inspection",
    "2️⃣ Manquants",
    "3️⃣ Doublons",
    "4️⃣ Variantes",
    "5️⃣ Mapping orgs",
    "6️⃣ Nettoyage orgs",
    "8️⃣ Incohérences",
    "9️⃣ Imputations",
    "🔟 Application qualité",
    "✅ Synthèse",
])


# ============================ ONGLET 0 : VUE D'ENSEMBLE =====================
with tabs[0]:
    st.subheader("Vue d'ensemble du pipeline")

    metric_chips([
        ("Étapes", "11"),
        ("Source", "✅" if RAW_CSV.exists() else "—"),
        ("Sortie", "✅" if CLEANED_CSV.exists() else "—"),
        ("Rapports", str(len(list(REPORTS.glob("*.csv")))) if REPORTS.exists() else "0"),
    ])

    st.markdown(
        """
        Ce pipeline est structuré en deux phases :

        **Phase A — Analyse (lecture seule)**
        - **00** Conversion `.xlsx` → `.csv` (streaming)
        - **01** Inventaire (colonnes, lignes, mémoire)
        - **02** Valeurs manquantes
        - **03** Doublons exacts + clé métier
        - **04** Variantes de noms d'organismes (fuzzy)
        - **08** Incohérences (dates, postaux, montants…)
        - **09** Propositions d'imputation (BN, type, province, traductions)

        **Phase B — Validation humaine + Application**
        - Édition des mappings (onglets 5️⃣ et 9️⃣)
        - **06** Nettoyage des organismes + déduplication
        - **10** Application des corrections qualité (L1+L2+L3)
        - **07** Synthèse avant/après

        Chaque correction passe par un **CSV éditable** : tu valides ou
        rejettes ligne par ligne avant que rien ne soit modifié dans les
        données.
        """
    )


# ============================ ONGLET 1 : CONVERSION =========================
with tabs[1]:
    st.subheader("0️⃣ Conversion xlsx → CSV")
    st.markdown(
        "openpyxl en mode `read_only` streame le fichier Excel ligne par ligne. "
        "RAM constante, peu importe la taille du fichier."
    )
    xlsx_in_raw = sorted(DATA_RAW.glob("*.xlsx"))
    if xlsx_in_raw:
        st.info(f"📂 Trouvé dans data/raw/ : {', '.join(p.name for p in xlsx_in_raw)}")
    else:
        st.warning(
            "Aucun .xlsx détecté dans data/raw/. "
            "Dépose un fichier via la barre latérale, ou tape un chemin absolu :"
        )
    custom_path = st.text_input(
        "Chemin xlsx (optionnel, sinon premier de data/raw/)",
        placeholder=r"C:\Users\xxrap\Downloads\fichier.xlsx",
    )
    if st.button("▶️ Lancer la conversion", key="run_00"):
        args = [custom_path] if custom_path else []
        with st.spinner("Conversion en cours…"):
            rc, out = run_script("00_convert_xlsx_to_csv.py", args)
        st.code(out, language="text")
        if rc == 0:
            st.success("Conversion terminée.")
        else:
            st.error(f"Échec (code {rc}).")


# ============================ ONGLET 2 : INSPECTION =========================
with tabs[2]:
    st.subheader("1️⃣ Inspection initiale")
    if st.button("▶️ Lancer l'inspection", key="run_01"):
        with st.spinner("Lecture chunkée…"):
            rc, out = run_script("01_inspect_file.py")
        st.code(out, language="text")
    if EDA_REPORT_MD.exists():
        st.markdown("#### Rapport généré (extrait)")
        content = EDA_REPORT_MD.read_text(encoding="utf-8")
        # Afficher uniquement la section "Inspection initiale"
        start = content.find("## Inspection initiale")
        snippet = content[start:start + 3000] if start != -1 else content[:2000]
        st.markdown(snippet)


# ============================ ONGLET 3 : MANQUANTS ==========================
with tabs[3]:
    st.subheader("2️⃣ Valeurs manquantes")
    if st.button("▶️ Lancer le comptage", key="run_02"):
        with st.spinner("Comptage chunké…"):
            rc, out = run_script("02_missingvalues.py")
        st.code(out, language="text")
    df = read_csv_safe(MISSING_REPORT_CSV)
    if not df.empty:
        col1, col2 = st.columns([1, 2])
        with col1:
            metric_chips([
                ("Colonnes analysées", f"{len(df):,}"),
                ("Lignes totales", f"{int(df['n_lignes_total'].iloc[0]):,}"),
                ("≥ 50% manquant", f"{int((df['pct_manquants']>=50).sum())}"),
                ("100% manquant", f"{int((df['pct_manquants']==100).sum())}"),
            ])
        with col2:
            top = df.head(15)
            st.bar_chart(top.set_index("colonne")["pct_manquants"], height=300)
        st.dataframe(df, width="stretch", hide_index=True)


# ============================ ONGLET 4 : DOUBLONS ===========================
with tabs[4]:
    st.subheader("3️⃣ Doublons")
    if st.button("▶️ Lancer la détection", key="run_03"):
        with st.spinner("Hashing chunké…"):
            rc, out = run_script("03_detect_duplicates.py")
        st.code(out, language="text")
    df = read_csv_safe(DUPLICATES_REPORT_CSV)
    if not df.empty:
        metric_chips([
            ("Groupes exacts", f"{int((df['type']=='exact_row').sum()):,}"),
            ("Groupes métier", f"{int((df['type']=='business_key').sum()):,}"),
            ("Max occurrences", f"{int(df['n_occurrences'].max()):,}"),
        ])
        st.dataframe(df.head(500), width="stretch", hide_index=True)
    else:
        st.info("Pas encore de rapport. Lance la détection.")


# ============================ ONGLET 5 : VARIANTES ==========================
with tabs[5]:
    st.subheader("4️⃣ Variantes d'organismes")
    if st.button("▶️ Lancer la détection fuzzy", key="run_04"):
        with st.spinner("Clustering fuzzy…"):
            rc, out = run_script("04_detect_text_variants.py")
        st.code(out, language="text")
    df = read_csv_safe(VARIANTS_REPORT_CSV)
    if not df.empty:
        metric_chips([
            ("Groupes", f"{df['groupe_id'].nunique():,}"),
            ("Variantes", f"{len(df):,}"),
            ("Sim. moyenne", f"{df['similarite'].mean():.0f}"),
        ])
        st.dataframe(df, width="stretch", hide_index=True)


# ============================ ONGLET 6 : MAPPING ORGS =======================
with tabs[6]:
    st.subheader("5️⃣ Mapping de nettoyage — édition")
    st.caption(
        "Génère puis ÉDITE le mapping variante → canonique. "
        "Met `valider=0` pour ignorer une correction, ou corrige `canonique`."
    )
    cols = st.columns(2)
    with cols[0]:
        if st.button("▶️ Générer le mapping", key="run_05"):
            with st.spinner("Génération…"):
                rc, out = run_script("05_build_cleaning_mapping.py")
            st.code(out, language="text")
    with cols[1]:
        if CLEANING_MAPPING_CSV.exists() and st.button("💾 Sauvegarder le mapping édité", key="save_05"):
            edited = st.session_state.get("mapping_edited_df")
            if edited is not None:
                save_edited_mapping(CLEANING_MAPPING_CSV, edited, "cleaning_mapping")

    df = read_csv_safe(CLEANING_MAPPING_CSV)
    if not df.empty:
        st.markdown("##### Éditer (clique sur une cellule)")
        edited = st.data_editor(
            df,
            width="stretch",
            hide_index=True,
            num_rows="dynamic",
            column_config={
                "valider": st.column_config.NumberColumn(
                    "Valider", min_value=0, max_value=1, step=1,
                    help="1 = appliquer, 0 = ignorer",
                ),
                "confiance": st.column_config.NumberColumn(format="%.2f") if "confiance" in df.columns else None,
            },
            key="mapping_editor",
        )
        st.session_state["mapping_edited_df"] = edited


# ============================ ONGLET 7 : NETTOYAGE ORGS =====================
with tabs[7]:
    st.subheader("6️⃣ Nettoyage des organismes + déduplication")
    st.markdown(
        "Applique le mapping validé en streaming. Strip/casse, "
        "remplacement organisme, suppression des doublons exacts."
    )
    if st.button("▶️ Lancer le nettoyage", key="run_06"):
        with st.spinner("Streaming…"):
            rc, out = run_script("06_clean_file.py")
        st.code(out, language="text")
    file_exists_chip("Fichier nettoyé", CLEANED_CSV)
    if CLEANED_CSV.exists():
        with CLEANED_CSV.open("rb") as f:
            st.download_button(
                "⬇️ Télécharger le CSV nettoyé",
                f,
                file_name=CLEANED_CSV.name,
                mime="text/csv",
            )


# ============================ ONGLET 8 : INCOHÉRENCES =======================
with tabs[8]:
    st.subheader("8️⃣ Incohérences (L4 — flag-and-report)")
    st.caption(
        "Détecte dates inversées, montants négatifs, codes postaux invalides, "
        "ville/province incohérent. **Aucune modification**, juste un rapport."
    )
    if st.button("▶️ Lancer la détection", key="run_08"):
        with st.spinner("Checks ligne par ligne…"):
            rc, out = run_script("08_detect_incoherences.py")
        st.code(out, language="text")
    df = read_csv_safe(QUALITY_ISSUES_CSV)
    if not df.empty:
        types = df["type_incident"].value_counts()
        metric_chips([("Total incidents", f"{len(df):,}")] +
                     [(t, f"{n:,}") for t, n in types.head(4).items()])
        st.bar_chart(types, height=260)
        # Filtre interactif par type
        sel = st.multiselect(
            "Filtrer par type", sorted(df["type_incident"].unique()),
            default=list(types.head(3).index),
        )
        view = df[df["type_incident"].isin(sel)] if sel else df
        st.dataframe(view.head(500), width="stretch", hide_index=True)


# ============================ ONGLET 9 : IMPUTATIONS ========================
with tabs[9]:
    st.subheader("9️⃣ Propositions d'imputation (L2 — éditables)")
    st.caption(
        "Génère 4 mappings d'imputation. Édite la colonne `valider` "
        "ou les valeurs, puis sauvegarde avant l'étape 10."
    )
    if st.button("▶️ Générer les propositions", key="run_09"):
        with st.spinner("Collecte des bases d'imputation…"):
            rc, out = run_script("09_propose_imputations.py")
        st.code(out, language="text")

    sub_tabs = st.tabs([
        "BN ↔ Nom légal",
        "Type bénéficiaire",
        "Province (FSA)",
        "Traductions EN↔FR",
    ])

    mapping_specs = [
        ("bn", BN_INFERENCE_CSV, "bn_inference"),
        ("type", RECIPIENT_TYPE_INFERENCE_CSV, "recipient_type_inference"),
        ("prov", PROVINCE_INFERENCE_CSV, "province_inference"),
        ("trans", TRANSLATION_MEMORY_CSV, "translation_memory"),
    ]

    for tab, (key, path, label) in zip(sub_tabs, mapping_specs):
        with tab:
            df = read_csv_safe(path)
            if df.empty:
                st.info(f"Aucune donnée. Lance l'étape 9 d'abord.")
                continue
            c1, c2 = st.columns([1, 4])
            with c1:
                st.metric("Lignes", f"{len(df):,}")
                if "confiance" in df.columns:
                    st.metric("Confiance moy.", f"{df['confiance'].mean():.2f}")
            with c2:
                if "confiance" in df.columns:
                    st.bar_chart(
                        df["confiance"].round(1).value_counts().sort_index(),
                        height=180,
                    )

            edited = st.data_editor(
                df,
                width="stretch",
                hide_index=True,
                key=f"editor_{key}",
                column_config={
                    "valider": st.column_config.NumberColumn(
                        "Valider", min_value=0, max_value=1, step=1,
                    ),
                    "confiance": (
                        st.column_config.NumberColumn(format="%.2f")
                        if "confiance" in df.columns else None
                    ),
                },
            )
            if st.button(f"💾 Sauvegarder {label}", key=f"save_{key}"):
                save_edited_mapping(path, edited, label)


# ============================ ONGLET 10 : APPLICATION QUALITÉ ===============
with tabs[10]:
    st.subheader("🔟 Application des corrections qualité")
    st.markdown(
        "Applique en streaming : **L1** normalisations, **L2** imputations validées, "
        "**L3** sentinelles (selon options sidebar). Ajoute la colonne `quality_flags`."
    )
    args: list[str] = []
    if st.session_state.get("fill_categorical"):
        args.append("--fill-categorical")
    if st.session_state.get("fill_naics"):
        args.append("--fill-naics")
    st.caption(f"Arguments transmis : `{' '.join(args) or '(aucun)'}`")
    if st.button("▶️ Appliquer", key="run_10"):
        with st.spinner("Application en streaming…"):
            rc, out = run_script("10_apply_quality_fixes.py", args)
        st.code(out, language="text")
    # Afficher un échantillon avec les flags
    if CLEANED_CSV.exists():
        try:
            sample = pd.read_csv(CLEANED_CSV, encoding=CSV_ENCODING, nrows=200, dtype=str)
            if "quality_flags" in sample.columns:
                flagged = sample[sample["quality_flags"].fillna("") != ""]
                if not flagged.empty:
                    st.markdown("##### Aperçu — lignes avec flags qualité")
                    st.dataframe(
                        flagged[["quality_flags"] + [c for c in flagged.columns if c != "quality_flags"]].head(50),
                        width="stretch",
                        hide_index=True,
                    )
        except Exception as e:
            st.warning(f"Aperçu indisponible : {e}")


# ============================ ONGLET 11 : SYNTHÈSE ==========================
with tabs[11]:
    st.subheader("✅ Synthèse finale")
    if st.button("▶️ Générer la synthèse", key="run_07"):
        with st.spinner("Comparaison avant/après…"):
            rc, out = run_script("07_final_summary.py")
        st.code(out, language="text")

    if EDA_REPORT_MD.exists():
        with EDA_REPORT_MD.open("rb") as f:
            st.download_button(
                "⬇️ Télécharger eda_report.md",
                f,
                file_name=EDA_REPORT_MD.name,
                mime="text/markdown",
            )
    if CLEANED_CSV.exists():
        with CLEANED_CSV.open("rb") as f:
            st.download_button(
                "⬇️ Télécharger fichier_nettoye.csv",
                f,
                file_name=CLEANED_CSV.name,
                mime="text/csv",
            )

    if EDA_REPORT_MD.exists():
        st.markdown("---")
        st.markdown("#### Rapport EDA complet")
        st.markdown(EDA_REPORT_MD.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Footer
# ---------------------------------------------------------------------------
st.markdown(
    """
    <div style="text-align:center; margin-top:2.5rem; opacity:0.6; font-size:0.85rem;">
      big-File-EDA · pipeline streaming pandas/openpyxl/rapidfuzz ·
      mode 100% local, aucune donnée ne quitte ta machine.
    </div>
    """,
    unsafe_allow_html=True,
)
