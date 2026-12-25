---
tracker_id: ""
id: 1
type: story
title: "Sauvegarder, restaurer et vérifier un dépôt Restic local"
parent: "epic-socle-restic-local"
covers: ["REQ-01", "REQ-02", "REQ-03", "REQ-04", "REQ-05", "REQ-06"]
okrs: []
invariants: ["INV-1", "INV-2", "INV-3"]
context:
  - "Architecture et Plan de Backup Distribué Multi-Cloud.md"
after: []
assignee: ""
refined: true
hitl: false
risk: high
---

# Sauvegarder, restaurer et vérifier un dépôt Restic local

## Description

Un client Restic initialise, sauvegarde, restaure et vérifie un dépôt persistant via l’API REST v2 locale. Le backend local conserve les objets et le catalogue nécessaires au cycle, y compris les listings, les lectures par plage et les verrous.

## Requirements

- **REQ-01 — Opérations REST v2 :** WHEN Restic exécute `init`, `backup`, `restore` ou `check`, le service shall répondre selon le protocole REST v2 nécessaire à ces opérations.
- **REQ-02 — Listings :** WHEN Restic liste une collection, le service shall retourner un listing JSON REST v2 valide sans charger toute la collection en mémoire.
- **REQ-03 — Lecture par plage :** WHEN Restic demande une plage valide, le service shall retourner exactement les octets demandés avec les en-têtes de plage correspondants.
- **REQ-04 — Plage invalide :** IF Restic demande une plage hors bornes, THEN le service shall répondre 416 sans modifier le dépôt.
- **REQ-05 — Verrous :** WHEN Restic crée, lit, liste ou supprime un verrou, le service shall appliquer le contrat REST v2 et persister le verrou localement.
- **REQ-06 — Persistance :** WHEN Restic écrit un objet, le service shall conserver durablement ses octets et métadonnées dans le backend local.

## Invariants & Boundaries

- Binding invariants: INV-1 (Écritures SQLite sérialisées), INV-2 (Verrous locaux), INV-3 (Intégrité du dépôt)
- Must not change: les verrous Restic restent locaux à SQLite; aucun fournisseur cloud ni Reed–Solomon n’est utilisé dans cette story.

## Verification

| Case / ID | Input / Condition | Expected Observable Output | Check Method |
| --- | --- | --- | --- |
| REQ-01, REQ-06 | `restic init` puis sauvegarde de 50 Mo | Le dépôt est créé et les objets sont persistés localement | E2E avec le vrai client Restic et `LocalFsBackend` |
| REQ-02 | Lister les objets du dépôt | JSON REST v2 valide, rendu progressivement | Test d’intégration avec une collection de dépôt |
| REQ-03 | Restaurer un fichier via une requête Range valide | Les octets reçus correspondent exactement à la plage | Test API Range puis restauration |
| REQ-04 | Requête Range au-delà de la taille de l’objet | HTTP 416, aucun changement du dépôt | Test négatif API |
| REQ-05 | Créer, relire, lister et supprimer un verrou | Les réponses correspondent au contrat REST v2 et l’état reste local | Test API locks et inspection SQLite |

Verify: exécuter `restic init`, `backup` de 50 Mo, `restore`, comparer le SHA-256 du fichier restauré à la source, puis lancer `restic check --read-data`; arrêter et redémarrer le service avant la restauration afin de vérifier la persistance.

## References

- parent — _bmad-output/epic-socle-restic-local/epic-socle-restic-local.md, sections Requirements et Invariants
- architecture — Architecture et Plan de Backup Distribué Multi-Cloud.md, sections 5, 7.1–7.3, 12.2 et 14/v0

## Notes

- Decision: 2026-12-25 — Vérification de risque supplémentaire : redémarrer le service après sauvegarde, puis restaurer le même snapshot.
