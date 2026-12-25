---
tracker_id: ""
id: 2
type: story
title: "Purger un dépôt Restic sans incohérence"
parent: "epic-socle-restic-local"
covers: ["REQ-07", "REQ-08"]
okrs: []
invariants: ["INV-1", "INV-3"]
context:
  - "Architecture et Plan de Backup Distribué Multi-Cloud.md"
after: [1]
assignee: ""
refined: true
hitl: false
risk: high
---

# Purger un dépôt Restic sans incohérence

## Description

Restic supprime les snapshots et les objets qui ne sont plus référencés au moyen de `forget --prune`. Le catalogue SQLite reste cohérent quand plusieurs opérations d’écriture se chevauchent.

## Requirements

- **REQ-07 — Suppression et purge :** WHEN Restic exécute `forget --prune`, le service shall supprimer les objets retirés du dépôt sans laisser de références incohérentes.
- **REQ-08 — Écritures concurrentes :** WHEN vingt opérations SQLite sont exécutées concurremment, le service shall les terminer sans erreur `SQLITE_BUSY`.

## Invariants & Boundaries

- Binding invariants: INV-1 (Écritures SQLite sérialisées), INV-3 (Intégrité du dépôt)
- Must not change: aucune suppression cloud, aucun worker de maintenance et aucun encodage Reed–Solomon dans cette story.

## Verification

| Case / ID | Input / Condition | Expected Observable Output | Check Method |
| --- | --- | --- | --- |
| REQ-07 | Exécuter `restic forget --prune` sur un dépôt avec snapshots supprimables | Les objets retirés ne sont plus listés et le dépôt reste lisible | E2E avec le vrai client Restic |
| REQ-08 | Exécuter vingt opérations d’écriture SQLite simultanées | Toutes terminent sans `SQLITE_BUSY` et sans état partiel | Test concurrent sur le dépôt local |

Verify: exécuter `restic forget --prune`, puis `restic check --read-data`; lancer le test de vingt opérations concurrentes et confirmer l’absence de `SQLITE_BUSY` ainsi que la cohérence du catalogue.

## References

- parent — _bmad-output/epic-socle-restic-local/epic-socle-restic-local.md, sections Requirements et Invariants
- architecture — Architecture et Plan de Backup Distribué Multi-Cloud.md, sections 5, 7.2 et 14/v0

## Notes

- Decision: 2026-12-25 — Vérification de risque supplémentaire : exécuter `restic check --read-data` après la purge.
