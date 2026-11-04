---
name: cube
description: >
  Interroger les cubes de données de l'Université de Lausanne (UNISIS S3, Statistiques en
  Self-Service) par le CLI `cube` : étudiants, personnel, finances, recherche, enseignement,
  infrastructures. Utiliser ce skill dès que l'utilisateur demande un chiffre ou une
  statistique de l'UNIL (effectifs, EPT, diplômes, publications, taux, surfaces, budgets),
  mentionne « cube » ou « S3 », ou veut explorer les cubes du lac UNISIS, même sans nommer
  le CLI.
user-invocable: true
metadata:
  version: "2.0.0"
---

# cube

`cube` répond aux questions chiffrées sur l'UNIL à partir des cubes du lac UNISIS.
Il se décrit lui-même par deux portes :

1. `cube schema` : le catalogue des cubes (`--search` pour filtrer), puis
   `cube schema <cube>` (niveau 1), puis `cube schema <cube> <dimension>` (valeurs).
2. `cube <commande> --help` : rappel de syntaxe.

Chaque nom de cube, de mesure, de dimension, de segment et chaque valeur viennent de ces
deux portes. Les actions rendent du JSON ; une erreur donne la commande corrigée, à relancer.
Par MCP (`cube mcp serve`), ces actions sont les outils `schema`, `query` et `sql`.

## Règles

- Lire le niveau 1 du cube avant toute requête, et partir de l'exemple qui s'approche le
  plus de la question.
- Suivre les pièges du cube (`pitfalls`) dans la requête.
- Si la question ne donne pas la valeur d'un filtre obligatoire (`filters.required`),
  demander cette valeur à l'utilisateur avant de lancer la requête.
- Rappeler dans la réponse les pièges qui s'appliquent (périmètre, mesure non additive,
  choix de la mesure).
- Quand plusieurs cubes ou mesures conviennent, dire lequel est retenu et pourquoi, ou
  poser la question.
