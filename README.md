# big-File-EDA — Pipeline EDA & nettoyage de gros fichiers administratifs

[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/)
[![Streamlit UI](https://img.shields.io/badge/UI-Streamlit-FF4B4B.svg)](https://streamlit.io/)
[![License MIT](https://img.shields.io/badge/license-MIT-green.svg)](#licence)
[![Memory-constant](https://img.shields.io/badge/RAM-constante%20(streaming)-success)](#pourquoi-ce-projet)

Pipeline Python **11 étapes + UI Streamlit** pour explorer, détecter les
problèmes de qualité, puis nettoyer un fichier `.xlsx` ou `.csv` de
plusieurs Go (subventions, contributions, identifiants, dates, montants,
codes postaux, organismes…). Tout fonctionne en **streaming chunké** : la
RAM reste constante quelle que soit la taille du fichier.

**Principe directeur** : aucune ligne n'est jamais modifiée sans qu'un
rapport éditable n'ait été présenté à l'humain — la validation peut se
faire dans un CSV ou directement dans l'UI.

## Pourquoi ce projet

Les fichiers de divulgation administrative (open data fédéral canadien,
fichiers Excel produits par des saisies manuelles, exports d'ERP) sont
typiquement :

- **trop gros** pour `pandas.read_excel` ou `df = pd.read_csv()` complet
  (RAM saturée, kernel crash) ;
- **incohérents** dans les noms d'organismes (`UQAM`, `U.Q.A.M.`,
  `Université du Québec à Montréal`, `?QAM` à cause d'un mauvais
  encodage) ;
- **lacunaires** sur des colonnes critiques (codes postaux, types de
  bénéficiaire, numéros d'entreprise) ;
- **mélangés** au niveau des formats (dates `2020-03-15 00:00:00`,
  montants en string, accents traités différemment selon la source).

Ce projet adresse ces 4 problèmes de bout en bout, sans jamais corriger
en aveugle.

## Fonctionnalités

- 🧮 **Streaming partout** — conversion `xlsx → csv` via `openpyxl
  read_only`, traitement chunké pandas (`chunksize=100k` par défaut).
- 🔍 **Détection multi-niveau** — manquants, doublons exacts + clé métier,
  variantes orthographiques par fuzzy matching (`rapidfuzz`).
- 🧠 **Imputation déductive** — propositions de Business Number par nom
  légal, type de bénéficiaire par groupe, province par code postal,
  traductions EN↔FR observées.
- ✅ **Validation humaine** — chaque correction passe par un CSV éditable
  avec colonne `valider` (1/0). Pipeline pause → édition → application.
- 🏷️ **Audit trail** — colonne `quality_flags` ajoutée à la sortie
  (`postal_normalized|date_iso|province_inferred|…`).
- 🖥️ **UI Streamlit** — interface web locale qui guide n'importe qui
  à travers les 11 étapes via upload, boutons et tables éditables.
- 📊 **Rapports automatiques** — `eda_report.md`, `cleaning_decisions.md`,
  `quality_issues_report.csv`, et 4 mappings d'inférence.

## Démarrage rapide

```powershell
git clone https://github.com/GirardRaphael/EDA_agents_nettoyage_de_fichier_volumineux.git
cd EDA_agents_nettoyage_de_fichier_volumineux

python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Option A — UI guidée (recommandé)
streamlit run src/ui_app.py
# → ouvre http://localhost:8501, dépose ton fichier, clique sur "Lancer" à chaque étape.

# Option B — CLI complète
python src/00_convert_xlsx_to_csv.py "C:\chemin\source.xlsx"
python src/01_inspect_file.py
python src/02_missingvalues.py
python src/03_detect_duplicates.py
python src/04_detect_text_variants.py
python src/05_build_cleaning_mapping.py
# ── ouvrir reports/cleaning_mapping.csv, valider/corriger, sauvegarder ──
python src/06_clean_file.py
python src/08_detect_incoherences.py
python src/09_propose_imputations.py
# ── éditer reports/{bn,recipient_type,province,translation_memory}_inference.csv ──
python src/10_apply_quality_fixes.py --fill-categorical --fill-naics
python src/07_final_summary.py
```

> Le pipeline est conçu pour Windows (PowerShell) mais fonctionne tel
> quel sur macOS/Linux — remplace `.\.venv\Scripts\Activate.ps1` par
> `source .venv/bin/activate`.

## Captures de l'UI

L'UI Streamlit (sleek, layout wide, palette violet/rose) offre :

- **Sidebar** : upload `.xlsx`/`.csv` + état du pipeline + options L3.
- **12 onglets** : un par étape, du résumé à la synthèse finale.
- **`st.data_editor`** sur 5 mappings : valide/rejette ligne par ligne,
  ou corrige les valeurs canoniques directement.
- **Bar charts** : pourcentage de manquants, types d'incidents, etc.
- **Téléchargements** : CSV nettoyé + rapport Markdown.

## Cas d'usage

Initialement développé sur le fichier canadien de divulgation des octrois
de subventions et contributions (~225 000 lignes × 42 colonnes), mais
réutilisable sur tout fichier tabulaire administratif présentant les
mêmes pathologies :

- registres d'entreprises,
- fichiers RH (employés multi-sources),
- catalogues produits multi-fournisseurs,
- exports comptables historiques.

Il suffit d'adapter les noms de colonnes dans `src/utils.py`
(`DEFAULT_ORG_COLUMN_CANDIDATES`, `DATE_COLUMNS`, etc.).

## Arborescence

```
big-File-EDA/
├── data/
│   ├── raw/                    # fichier_original.csv (généré par 00)
│   └── processed/              # fichier_nettoye.csv  (généré par 06)
├── reports/                    # rapports CSV + Markdown
├── src/                        # scripts numérotés 00 → 10 + UI
│   ├── utils.py                # helpers partagés (normalize, chunks, md)
│   ├── 00_convert_xlsx_to_csv.py
│   ├── 01_inspect_file.py
│   ├── 02_missingvalues.py
│   ├── 03_detect_duplicates.py
│   ├── 04_detect_text_variants.py
│   ├── 05_build_cleaning_mapping.py
│   ├── 06_clean_file.py
│   ├── 07_final_summary.py
│   ├── 08_detect_incoherences.py   # checks qualité L4 (flag-and-report)
│   ├── 09_propose_imputations.py   # mappings L2 éditables (BN, type, province, traductions)
│   ├── 10_apply_quality_fixes.py   # normalisations L1 + imputations L2 + sentinelles L3
│   └── ui_app.py                   # UI Streamlit
├── requirements.txt
└── README.md
```

## Installation

```powershell
# Optionnel mais recommandé : environnement virtuel
python -m venv .venv
.\.venv\Scripts\Activate.ps1

pip install -r requirements.txt
```

> Le projet utilise pandas avec `chunksize`, openpyxl en mode `read_only`,
> rapidfuzz, unidecode et tqdm. Aucune dépendance lourde au-delà.

## Exécution étape par étape

Tous les scripts se lancent depuis la **racine du projet**.

### 0. Conversion .xlsx → .csv (une seule fois)

`pandas.read_excel` charge tout en RAM. Pour un gros fichier on convertit
d'abord en CSV avec un streaming bas niveau via openpyxl.

```powershell
python src/00_convert_xlsx_to_csv.py "C:/chemin/vers/source.xlsx"
```

Si aucun chemin n'est passé, le script cherche un `.xlsx` dans `data/raw/`.
Sortie : `data/raw/fichier_original.csv`.

### 1. Inspection initiale

```powershell
python src/01_inspect_file.py
```

Produit `reports/eda_report.md` (section **Inspection initiale**) :
colonnes, nombre de lignes, mémoire estimée, aperçu.

### 2. Valeurs manquantes

```powershell
python src/02_missingvalues.py
```

Sorties :
- `reports/missing_values_report.csv` — par colonne, n_manquants et %.
- Ajout d'une section dans `reports/eda_report.md`.

### 3. Détection de doublons

```powershell
python src/03_detect_duplicates.py
```

Détecte deux types de doublons :
- **exacts** (toutes colonnes identiques, hashées),
- **clé métier** (identifiant + date + montant + organisme).

Sortie : `reports/duplicates_report.csv`. **Aucune suppression à ce stade.**

### 4. Détection des variantes d'organismes (fuzzy matching)

```powershell
python src/04_detect_text_variants.py
```

Détecte UQAM / U.Q.A.M. / Université du Québec à Montréal / etc. via :
1. Normalisation (suppression accents, casse, ponctuation),
2. Fuzzy clustering (rapidfuzz, seuil 88).

Sortie : `reports/organization_variants_report.csv` (groupe, canonique
proposé, variantes, score de similarité).

### 5. Construction du mapping de nettoyage

```powershell
python src/05_build_cleaning_mapping.py
```

Convertit le rapport de variantes en mapping **éditable** :
`reports/cleaning_mapping.csv` avec les colonnes :

| variante | canonique | valider | groupe_id | n_occurrences | similarite |
|---|---|---|---|---|---|

> **🛑 Étape de validation humaine — obligatoire.**
> Ouvre `cleaning_mapping.csv` (Excel, LibreOffice, VS Code), vérifie les
> propositions et mets `valider=0` sur les fausses correspondances. Tu
> peux aussi corriger la colonne `canonique` à la main. Sauvegarde.

### 6. Application du nettoyage

```powershell
python src/06_clean_file.py
```

Pipeline en streaming :
- Strip + écrasement des espaces multiples sur toutes les colonnes texte.
- Remplacement variante → canonique selon `cleaning_mapping.csv`
  (uniquement les lignes avec `valider=1`).
- Suppression des doublons exacts via set de hashes.

Sorties :
- `data/processed/fichier_nettoye.csv`
- Section dans `reports/cleaning_decisions.md` (mapping appliqué, stats).

### 7. Synthèse finale

```powershell
python src/07_final_summary.py
```

Compare avant/après : nombre de lignes, manquants, organismes uniques.
Ajoute la section finale à `reports/eda_report.md`.

### 8. Détection des incohérences (qualité L4)

```powershell
python src/08_detect_incoherences.py
```

Parcours chunké, signalement (sans modification) de :
- codes postaux invalides,
- dates inversées ou hors plage,
- montants non numériques / négatifs,
- devise étrangère orpheline,
- ville/province incohérente.

Sortie : `reports/quality_issues_report.csv`.

### 9. Propositions d'imputation (qualité L2)

```powershell
python src/09_propose_imputations.py
```

Génère 4 mappings éditables (colonne `valider`) :
- `reports/bn_inference.csv` — nom légal → Business Number,
- `reports/recipient_type_inference.csv` — nom légal → type bénéficiaire,
- `reports/province_inference.csv` — 1ère lettre code postal → province,
- `reports/translation_memory.csv` — paires EN↔FR observées.

> Édite ces CSV (ou utilise l'UI) puis lance l'étape 10.

### 10. Application des corrections qualité

```powershell
python src/10_apply_quality_fixes.py
# Options L3 (opt-in) :
python src/10_apply_quality_fixes.py --fill-categorical --fill-naics
```

Applique en streaming :
- **L1** normalisations déterministes (postal, dates ISO, montants, BN, NAICS, zéro-largeur),
- **L2** imputations validées des 4 mappings de l'étape 9,
- **L3** sentinelles `"INCONNU"` / `"999999"` (opt-in).

Ajoute la colonne `quality_flags` à la sortie pour traçabilité.
Sortie mise à jour : `data/processed/fichier_nettoye.csv`.

### UI Streamlit (interface graphique)

```powershell
streamlit run src/ui_app.py
```

Interface web locale (http://localhost:8501) qui permet à n'importe qui de :
- déposer un fichier `.xlsx` ou `.csv`,
- lancer chaque étape avec un bouton,
- visualiser les valeurs manquantes, doublons, variantes, incohérences,
- éditer les mappings de proposition (colonne `valider`) directement dans un tableau,
- télécharger le CSV final et les rapports.

## Vue d'ensemble du pipeline

```
xlsx source
   │
   ▼  [00] streaming openpyxl
data/raw/fichier_original.csv
   │
   ├──► [01] inspection           ─► reports/eda_report.md
   ├──► [02] valeurs manquantes   ─► reports/missing_values_report.csv
   ├──► [03] doublons             ─► reports/duplicates_report.csv
   ├──► [04] variantes orgs       ─► reports/organization_variants_report.csv
   ├──► [08] incohérences L4      ─► reports/quality_issues_report.csv
   └──► [09] propositions L2      ─► reports/bn_inference.csv
                                     reports/recipient_type_inference.csv
                                     reports/province_inference.csv
                                     reports/translation_memory.csv
                                                │
                                                ▼
                              [05] mapping orgs ─► reports/cleaning_mapping.csv
                                                │
                              ╔═════ ÉDITION HUMAINE (CSV ou UI Streamlit) ═════╗
                                                │
                                                ▼
                              [06] nettoyage orgs + dédup
                                                │
                                                ▼
                              [10] qualité L1+L2+L3
                                                │
                                                ▼
                              data/processed/fichier_nettoye.csv (+ quality_flags)
                                                │
                                                ▼
                              [07] synthèse  ─► reports/eda_report.md (final)
```

## Contraintes respectées

| # | Contrainte | Implémentation |
|---|---|---|
| 1 | Fichier potentiellement très volumineux | Conversion xlsx→CSV streaming + lecture CSV chunkée (100k lignes). |
| 2 | pandas + chunksize | Centralisé dans `utils.iter_csv_chunks`. |
| 3 | Pas de correction sans rapport | Étape 05 produit un mapping éditable + colonne `valider`. |
| 4 | Rapports CSV + Markdown | Chaque étape écrit son CSV ET ajoute une section au .md. |
| 5 | Normalisation des organismes | `utils.normalize_text` (unidecode + lower + suppression ponctuation). |
| 6 | Fuzzy matching | `rapidfuzz.token_set_ratio`, seuil 88, union-find. |
| 7 | Code lisible et robuste | Modules courts, commentés, erreurs explicites en cas de fichier manquant. |
| 8 | README pas à pas | Ce fichier. |

## Configuration rapide

Tous les paramètres ajustables sont dans `src/utils.py` :
- `CHUNK_SIZE` (défaut 100 000)
- `CSV_ENCODING` (défaut `utf-8-sig`)
- `DEFAULT_ORG_COLUMN_CANDIDATES` (noms de colonnes essayés en premier)

Le seuil fuzzy se règle dans `src/04_detect_text_variants.py` :
`FUZZY_THRESHOLD = 88`.

## Pipeline en une seule commande (PowerShell)

Une fois le mapping validé manuellement, l'enchaînement complet :

```powershell
python src/00_convert_xlsx_to_csv.py "C:/chemin/source.xlsx"; `
python src/01_inspect_file.py; `
python src/02_missingvalues.py; `
python src/03_detect_duplicates.py; `
python src/04_detect_text_variants.py; `
python src/05_build_cleaning_mapping.py
# ── ouvrir reports/cleaning_mapping.csv, valider/corriger, sauvegarder ──
python src/06_clean_file.py; `
python src/08_detect_incoherences.py; `
python src/09_propose_imputations.py
# ── éditer reports/{bn,recipient_type,province,translation_memory}_inference.csv ──
python src/10_apply_quality_fixes.py --fill-categorical --fill-naics; `
python src/07_final_summary.py
```

## Architecture des niveaux d'intervention

Le pipeline applique 4 **niveaux gradués** pour traiter les valeurs
manquantes / incohérentes — chaque transformation est tracée dans la
colonne `quality_flags` du CSV de sortie.

| Niveau | Description | Exemple | Application |
|---|---|---|---|
| **L1** | Normalisation déterministe sans perte | `K6A0B6` → `K6A 0B6`, `2020-03-15 00:00:00` → `2020-03-15` | Automatique |
| **L2** | Imputation déductive depuis une autre colonne | Province inférée du code postal, BN inféré du nom légal | Mapping CSV éditable → validation humaine → application |
| **L3** | Sentinelle explicite pour irrécupérable | `recipient_type` NA → `"INCONNU"` | Opt-in via flag CLI |
| **L4** | Flag-and-report sans correction | `agreement_start_date > agreement_end_date` | Rapport `quality_issues_report.csv` |

**Règle inflexible** : aucun montant financier (`agreement_value`) ni
identifiant légal (`ref_number`, `agreement_number`) n'est jamais imputé
en L2/L3 — uniquement L1 (format) et L4 (signalement).

## Données — confidentialité

Le fichier source brut **n'est jamais committé** dans le dépôt
(voir `.gitignore`). Les dossiers `data/raw/`, `data/processed/` et
`reports/` sont préservés via des fichiers `.gitkeep` mais leur contenu
reste local à ta machine. L'UI Streamlit tourne en **mode 100 % local**
(localhost) — aucune télémétrie, aucun upload externe.

## Contribuer

Issues et pull requests bienvenues. Quelques pistes ouvertes :

- ajout d'un script `11_compare_versions.py` pour diff entre deux runs ;
- intégration `polars` ou `duckdb` pour fichiers > 10 Go ;
- tests unitaires `pytest` sur `utils.normalize_*` ;
- support multi-feuilles Excel dans `00_convert_xlsx_to_csv.py` ;
- packaging `pyproject.toml` + `pipx install`.

## Licence

MIT — utilisation libre, attribution appréciée.

## Crédits

Conçu pour explorer le jeu de données canadien fédéral
[Divulgation des octrois de subventions et contributions](https://ouvert.canada.ca/data/fr/dataset/432527ab-7aac-4b09-9781-f53a7c4c39ed),
mais agnostique de la source.
