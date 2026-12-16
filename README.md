# cube — UNISIS S3 Cubes CLI

CLI pour interroger les cubes de la plateforme **UNISIS S3** (Statistiques en Self-Service) de l'Université de Lausanne. Les données sont lues dans le lac DuckLake UNISIS, par le service HTTP `semantic`.

## Fonctionnalités

- **Catalogue et exploration** — Parcours progressif des cubes disponibles, avec recherche par regex insensible aux accents
- **Requêtes structurées** — Mesures, dimensions, filtres, segments, tri et limite via des flags typés (pas besoin d'écrire du SQL)
- **SQL en lecture seule** — Sur les tables du lac, pour le groupe UNISIS
- **Deux lignes** — PROD par défaut, DEV sur option
- **Serveur MCP** — `cube mcp serve` sert `schema`, `query` et `sql` comme outils MCP

## Prérequis

- [Google Cloud SDK](https://cloud.google.com/sdk) (`gcloud`) — pour le jeton d'identité

```bash
gcloud auth login                         # compte UNIL : lecture des cubes
gcloud auth application-default login     # seulement pour 'cube feedback'
```

## Installation

### Homebrew (macOS / Linux)

```bash
brew tap unisis-unil/tools
brew install cube
```

### Script d'installation

```bash
curl -fsSL https://raw.githubusercontent.com/unisis-unil/cube-cli/main/install.sh | sh
```

### Depuis les sources

Nécessite [Rust](https://rustup.rs/) (édition 2021+) et [just](https://github.com/casey/just) :

```bash
just install      # Compile et installe cube dans ~/.cargo/bin/
```

## Développement

```bash
just              # Affiche toutes les tâches disponibles
just build        # Compile en mode debug
just release      # Compile en mode release optimisé
just test         # Lance tous les tests
just check        # Vérifie le code (clippy + fmt)
just fmt          # Formate le code
just bump patch   # Bump de version, commit, tag
```

## Lignes du lac

Chaque ligne a son service `semantic`. `cube` lit PROD par défaut.

| Ligne | Option | URL du service |
|-------|--------|----------------|
| PROD | (défaut) | `https://semantic.unisis.ch` |
| DEV | `--dev` | `https://semantic-dev.unisis.ch` |

L'option `--service <url>`, puis la variable `CUBE_SERVICE_URL`, remplacent l'URL de la
ligne (une valeur vide compte comme absente) ; `--dev` donné en même temps est alors sans
effet, et `cube` le signale sur stderr. La ligne TST (`--tst`) n'existe plus depuis le
17.12.2026 : seul le lac garde une ligne de test, sans service `semantic`.

```bash
cube schema                    # PROD
cube --dev schema              # DEV
cube --dev query etudiants --measure etudiants --filter semestre=2025A
cube --service https://hote:8443 schema
```

## Authentification

Chaque appel porte `Authorization: Bearer <jeton>`. Le jeton vient de
`CUBE_SERVICE_TOKEN` s'il est défini (applications, tests), sinon de
`gcloud auth print-identity-token` (compte UNIL, après `gcloud auth login`). Le jeton
de gcloud est gardé dans `~/.unisis-cube/identity-token` (droits 600) et réutilisé
jusqu'à 5 minutes avant son expiration ; si le service le refuse, `cube` en redemande un
à gcloud. Le jeton n'est jamais affiché.

Le service n'admet que les adresses UNIL (hors du campus : VPN UNIL) et les jetons Google
des personnes du groupe `ducklake@unisis.ch` ; un jeton d'application est refusé.

## Pour les agents LLM

`cube` suit la spécification [AI-native CLI](https://github.com/aclemen1/ai-native-cli) :

- un skill court est embarqué dans le binaire, à la même version que lui :

  ```bash
  cube skill show                    # SKILL.md (frontmatter compris)
  cube skill install --for claude    # ~/.claude/skills/cube/SKILL.md
  ```

  `--for` admet `claude`, `cursor`, `cline`, `codex`, `gemini`, `windsurf`, `copilot`, `pi` ;
- `cube schema` décrit les cubes en trois niveaux ; le niveau 1 donne les exemples à copier ;
- `cube mcp serve` sert `schema`, `query` et `sql` comme outils MCP (voir
  [Serveur MCP](#serveur-mcp)) ;
- chaque action rend une enveloppe JSON sur stdout :

  ```json
  {"ok": true, "result": {...}}
  {"ok": false, "error": {"code": 1, "kind": "user_error", "message": "..."}}
  ```

  Un code de sortie non nul accompagne toute erreur (2 pour une erreur d'arguments).
  `--format table|csv|text` donne une autre sortie ; `--version`, `--help` et
  `skill show` sortent du texte.

Les textes de l'aide, des erreurs et des avertissements sont en anglais, comme les champs
que `cube` ajoute (`examples`, `instructions`, `warnings`…) ; les champs du modèle gardent
les noms du service.

## Utilisation

### Explorer les cubes

```bash
cube schema                              # GET /catalog : catalogue (name, title, description, domain)
cube schema --search "réussite|cohorte"  # Filtrer par nom, titre ou description (regex, sans casse ni accents)
cube schema etudiants                    # GET /cubes/etudiants : niveau 1
cube schema etudiants semestre           # Toutes les valeurs d'une dimension (niveau 2)
```

Le niveau 1 donne, dans cet ordre : l'identité du cube (`name`, `title`, `description`,
`domain`, `table`, `grain`, `base_filter`), ses pièges (`pitfalls`), ses filtres
obligatoires et conseillés avec l'extrait de leurs valeurs (`filters`, listes `required` et
`recommended`), `instructions`, `examples`, les questions types (`sample_questions`), puis
`measures` (avec `unit`, `additivity`, `non_additive_dimension`), `segments`, `dimensions`
(avec `filter`, `pitfalls`, `parent` et l'extrait de leurs valeurs) et `hierarchies`. Les
autres champs du service suivent (`source`, `derived_from`, `file`). Les champs vides sont
omis.

- **Extrait des valeurs** : `distinct_count`, puis `min` et `max` (nombre, date), ou
  `values` (jusqu'à 20), ou `first_values` et `last_values` (10 chacune). Si le service ne
  le donne pas, `cube` le construit depuis le niveau 2 (colonnes `value` et `rows`), pour
  les seuls filtres obligatoires et conseillés.
- **`examples`** : 1 à 3 commandes `cube query` prêtes à copier, tirées du modèle :
  première mesure, segment cité dans les pièges (hors filtre de base `detail`, que le
  service applique toujours), chaque filtre obligatoire avec sa valeur la plus récente,
  puis une ventilation par racine de hiérarchie.
- **`instructions`** : quand le cube a des filtres obligatoires, la règle de demander leur
  valeur à l'utilisateur si la question ne la donne pas.

### Requêter

```bash
cube query etudiants --measure etudiants --filter semestre=2025A
cube query etudiants --measure etudiants --filter semestre=2025A --group-by faculte
cube query personnel --measure ept --filter annee=2024 --group-by faculte \
    --arrange ept:desc --limit 5 --format table
```

| Option | Rôle |
|---|---|
| `--measure` | mesures (plusieurs ; défaut : première mesure du cube, signalée dans `warnings`) |
| `--group-by` | dimensions |
| `--filter` / `--exclude` | `equals` / `notEquals`, groupés par dimension (même dimension : OU ; dimensions différentes : ET) |
| `--segment` | segments nommés du cube |
| `--arrange` | tri sur une mesure ou une dimension demandée (`membre:desc`) |
| `--limit` | nombre de lignes au plus |
| `--format` | `json` (défaut), `table`, `csv`, `text` |

Le résultat porte `rows`, `row_count`, `truncated` s'il y a lieu, et `warnings`.

- **Noms** : une mesure, une dimension ou un segment se donne par son `name`, ou par son
  `title` sans tenir compte de la casse ni des accents (`--group-by Faculté`). `cube` lit
  le niveau 1 du cube avant la requête pour cela. Un nom inconnu rend une erreur
  `user_error` qui cite les noms proches (ceux du service s'il en donne, sinon ceux de
  `cube`) et la commande corrigée.
- **Filtre obligatoire** : un filtre obligatoire du niveau 1 (`filters.required`) sans
  `--filter` fait refuser la requête avant l'appel au service ; l'erreur cite les valeurs récentes et la
  commande à compléter.
- **Valeur de filtre inconnue** : `warnings` relaie les avertissements du service
  (`dimension`, `value`, `message`, `suggestions`). Si le service n'en donne pas et que le
  résultat est vide ou nul, `cube` lit les valeurs des dimensions filtrées et signale de
  la même façon chaque valeur absente, avec les valeurs proches.

### SQL

```bash
cube sql "SELECT count(*) AS n FROM etu.etu_inscriptions_head_edge_union"
```

SQL en lecture seule sur les tables du lac (`FROM <domaine>.<table>`), réservé au groupe
UNISIS. Le champ `table` du niveau 1 donne la table d'un cube.

### Feedback

```bash
cube feedback "La commande query est très pratique !"
echo "Mon feedback détaillé" | cube feedback
```

Envoie un e-mail à l'équipe UNISIS ; demande `gcloud auth application-default login`.

## Serveur MCP

`cube mcp serve` sert les mêmes actions aux agents qui prennent leurs outils d'un serveur
MCP (Model Context Protocol, JSON-RPC 2.0 sur stdin et stdout, une ligne par message).

| Outil | Commande | Arguments |
|---|---|---|
| `schema` | `cube schema` | `cube`, `dimension`, `search` |
| `query` | `cube query` | `cube` (requis), `measure`, `segment`, `filter`, `exclude`, `group-by`, `arrange`, `limit` |
| `sql` | `cube sql` | `sql` (requis) |

- Les outils, leurs descriptions et leurs schémas d'entrée viennent de la même description
  que les commandes (`src/spec.rs`). Un argument porte le nom de l'option (`group-by` ;
  `group_by` est admis) ; une option de liste prend un tableau.
- Le résultat d'un appel est l'enveloppe JSON de la commande, en texte. Une erreur pose
  `isError: true` et garde le message correcteur.
- Le skill passe dans les `instructions` de `initialize`, précédé de la correspondance
  entre commandes et outils.
- `--dev` et `--service` valent pour toute la session ; le jeton est relu à
  chaque appel.
- `feedback`, `clean` et `skill` ne sont pas servis : ils agissent sur le monde ou sur le
  poste.

Configuration pour Claude Code, dans le `.mcp.json` d'un projet :

```json
{
  "mcpServers": {
    "cube": {"command": "cube", "args": ["mcp", "serve"]}
  }
}
```

ou, en ligne de commande : `claude mcp add cube -- cube mcp serve` (ajouter `--dev` après
`serve` pour la ligne DEV).

## Erreurs

| `kind` | `code` | Cas |
|---|---|---|
| `user_error` | 1 ou 400 | arguments invalides, nom inconnu, filtre obligatoire absent (1) ; requête refusée par le service (400) |
| `auth_error` | 401 | jeton absent ou refusé ; le message nomme la ligne, l'URL et la commande `gcloud` à lancer |
| `forbidden` | 403 | hors du campus sans VPN UNIL, hors du groupe `ducklake@unisis.ch`, ou `cube sql` hors du groupe UNISIS |
| `not_found` | 404 | cube ou route inconnus ; le message cite les cubes proches |
| `unreachable` | 503 | service injoignable ou indisponible (hors du campus : VPN UNIL) |
| `service_error` | 5xx ou 1 | erreur du service, réponse illisible, erreur locale |

## Depuis cube 1.x

cube 2 ne lit plus de cubes SQLite : `sync`, `key`, `snapshots`, `--select`,
`--no-aggregate` et `--indicator` n'existent plus. cube 1.x gardait des copies en clair
des cubes dans `~/.unisis-cube/cache/`, `cache-dev/` (et `cache-tst/`) : effacez-les.

```bash
cube clean            # avec confirmation
cube clean --yes      # sans confirmation
```
