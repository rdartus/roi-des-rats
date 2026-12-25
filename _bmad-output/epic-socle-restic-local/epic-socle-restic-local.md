---
tracker_id: ""
type: epic
title: "Socle local compatible Restic REST v2"
parent: ""
covers: []
okrs: []
invariants: [INV-1, INV-2, INV-3]
sources:
  - "Architecture et Plan de Backup Distribué Multi-Cloud.md"
companions: []
after: []
refined: true
risk: high
---

# Socle local compatible Restic REST v2

## Description

Cette epic livre un dépôt Restic REST v2 exécutable avec stockage local persistant, fondé sur le premier résultat vérifiable du plan d’implémentation. Elle couvre le cycle d’usage Restic nécessaire pour sauvegarder, restaurer, vérifier et purger un dépôt local.

## Outcome

Un utilisateur peut vérifier qu’un dépôt Restic local conserve et restitue fidèlement ses sauvegardes à travers le cycle `init`, `backup`, `restore`, `check` et `forget --prune`.

## OKRs

| ID | Measure | Baseline | Passable | Good | Excellent | How Measured | Owning Stories |
| --- | --- | --- | --- | --- | --- | --- | --- |

## Invariants

- **INV-1 — Écritures SQLite sérialisées :** Le service shall sérialiser les écritures SQLite dans un pool d’écriture unique et utiliser `BEGIN IMMEDIATE` pour chaque transaction d’écriture.
- **INV-2 — Verrous locaux :** Le service shall stocker les verrous Restic uniquement dans SQLite et n’émettre aucun appel cloud pour les gérer.
- **INV-3 — Intégrité du dépôt :** Le service shall conserver l’intégrité des objets du dépôt, vérifiée par le cycle Restic et les empreintes de contenu.

## Requirements

- **REQ-01 — Protocole Restic REST v2 :** WHEN un client Restic utilise les opérations du cycle de vie v0, le service shall répondre selon le protocole Restic REST v2.
- **REQ-02 — Listes JSON :** WHEN un client Restic liste une collection, le service shall retourner un listing JSON REST v2 valide sans charger toute la collection en mémoire.
- **REQ-03 — Lecture par plage :** WHEN un client demande une plage d’octets valide, le service shall retourner exactement les octets demandés avec les en-têtes de plage correspondants.
- **REQ-04 — Plage hors bornes :** IF une plage d’octets demandée dépasse les bornes de l’objet, THEN le service shall répondre 416 sans modifier le dépôt.
- **REQ-05 — Cycle de vie des verrous :** WHEN Restic crée, lit, liste ou supprime un verrou, le service shall appliquer le contrat REST v2 et persister les verrous localement.
- **REQ-06 — Persistance locale :** WHEN le dépôt reçoit un objet, le service shall conserver ses octets et métadonnées de façon persistante dans le backend local v0.
- **REQ-07 — Purge Restic :** WHEN Restic exécute `forget --prune`, le service shall supprimer les objets retirés du dépôt sans laisser de références incohérentes.
- **REQ-08 — Accès SQLite concurrents :** WHEN vingt opérations SQLite sont exécutées concurremment, le service shall les terminer sans erreur `SQLITE_BUSY`.

## Story Coverage Matrix

| Story | Chunky Vertical Slice | Requirements Covered | Binding Invariants | OKRs Moved |
| --- | --- | --- | --- | --- |
| **S1** | Sauvegarder, restaurer et vérifier un dépôt Restic local | REQ-01, REQ-02, REQ-03, REQ-04, REQ-05, REQ-06 | INV-1, INV-2, INV-3 | — |
| **S2** | Purger un dépôt Restic sans incohérence | REQ-07, REQ-08 | INV-1, INV-3 | — |

## Done when

- Le vrai client Restic réalise `init`, une sauvegarde de 50 Mo, une restauration dont l’empreinte correspond à la source, puis `check --read-data` contre `LocalFsBackend`.
- `restic forget --prune` termine et le dépôt reste cohérent après suppression.
- Vingt opérations SQLite concurrentes terminent sans `SQLITE_BUSY`.
- Les tests unitaires couvrent le contrat Range, les réponses 416 et les verrous locaux; `cargo clippy --all-targets -- -D warnings` et `cargo test` passent.

## Boundaries

- Inclus : l’API REST v2, le catalogue SQLite WAL, les verrous Restic locaux, le backend local 1:1, les listings, les lectures par plage et la vérification intégrée au cycle Restic.
- Non-goal : Reed–Solomon, placement et fournisseurs multi-cloud, transport rclone, quotas, authentification, workers de maintenance, Vault, reprise après désastre et déploiement Kubernetes.
- Non-goal : exposition en production; cette première livraison est locale et destinée aux tests, sans authentification ni terminaison TLS.

## References

- architecture — Architecture et Plan de Backup Distribué Multi-Cloud.md, sections 5, 7.1–7.3, 12.2 et 14/v0

## Notes

- Decision: 2026-12-25 — Créer une epic autonome pour le socle local; ne pas convertir automatiquement les versions v1–v6 en epics.
- Decision: 2026-12-25 — Garder le document d’architecture comme source canonique intacte; son SHA-256 initial est `ad8987f54a01921ae43f0cda6d11364edca3b4c07df0013b8199dfadda7dde9f`.
- Decision: 2026-12-25 — Aucun OKR ni baseline n’étant défini dans la source, utiliser les gates v0 comme critères de fin sans inventer de cible.
- Decision: 2026-12-25 — Risque élevé : une erreur peut compromettre l’intégrité ou la récupération des sauvegardes.
