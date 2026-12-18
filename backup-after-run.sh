#!/bin/bash
# =============================================================================
# Sauvegarde complete de la base APRES un run reussi du crawler.
# =============================================================================
#
# DEPUIS LE 2026-12-13 (decision de Philippe, DEPLOYMENT-021) : UNE SEULE
# SAUVEGARDE PAR LOT, EN FIN DE CHAINE. Ce script ne fait plus le dump lui-meme.
# Le dump complet part de tools/pv8-refresh-export.sh, une fois finis le crawler,
# le tmdb-movie-preprocess qui le suit et l'embedding-update d'apres : la base
# porte alors tout ce que le lot a produit, et le serveur de demo (ovh-pv8) se
# recharge depuis ce meme dump. Avant, un lot donnait jusqu'a trois dumps : le
# complet d'ici, le T2S de l'export, et le T2S du dimanche 04:30 (supprime).
#
# Ce que fait donc le passage normal : si pv8-refresh/ready.json nomme le lot de
# la sentinelle, la sauvegarde de fin de chaine existe ; le script ecrit alors le
# marqueur (qui retient run-if-new-dump.sh de refaire un dump de secours avant
# le run suivant ; il n'autorise plus la purge des fichiers de travail, faite des
# le succes du run depuis le 2026-12-18), affiche les commandes a lancer ensuite et previent sur
# Discord. Sinon il attend, sans rien faire.
#
# LE FILET, --dump : l'ancien comportement, un dump complet tout de suite.
# run-if-new-dump.sh l'appelle juste avant de lancer un nouveau run si le lot
# precedent n'est toujours pas sauvegarde (chaine bloquee, export en echec) : un
# nouveau run modifie la base et efface la sentinelle, la sauvegarde de fin de
# chaine de ce lot n'aurait alors plus jamais lieu.
#
# Ce qui suit decrit ce dump, valable pour --dump :
#
# POURQUOI ICI. Le bon moment pour sauvegarder la base, c'est quand le crawler
# vient de finir : les tables cibles portent le lot courant, l'etape 114 a retire
# les lignes des lots precedents et l'etape 115 a vide le staging de ses anciens
# lots. La base est alors dans son etat le plus propre et le plus petit de la
# semaine, et le prochain run ne la touchera pas avant trois ou quatre jours.
#
# POURQUOI PAS DANS LE CRAWLER. Le script de sauvegarde vit sur l'hote, dans
# /home/debian/docker/tools, qui n'est pas monte dans le conteneur du crawler.
# Une etape 116 ne pourrait donc pas l'appeler. La decision reste cote hote, ou
# elle a acces aux deux.
#
# COMMENT IL SAIT QU'UN RUN A REUSSI. Le conteneur tourne avec --rm : une fois
# sorti, il ne reste rien sur l'hote. Le volume partage est le seul terrain
# commun, donc un run reussi y depose last_successful_run.json (voir
# WikidataCrawler._write_success_sentinel). Ce script le lit, le compare au
# marqueur du dernier lot deja sauvegarde, et n'agit que si les deux different :
# un run donne declenche une sauvegarde et une seule, quel que soit le nombre de
# passages horaires.
#
# CE QUE FAIT LE SCRIPT APPELE (backupvaugouindb.sh, dans docker/tools depuis le
# 2026-08-31) : il source le .env de la pile de la base, dont le chemin est fixe
# dans le script lui-meme et surchargeable par ENV_FILE, puis lance mariadb-dump
# DANS le conteneur de la base (docker exec), et ecrit
# /backups/<base>-backup-<horodatage>.sql.gz, chemin interne au conteneur.
#
# POURQUOI ON VERIFIE MALGRE TOUT. Jusqu'au 2026-08-31, ce script se terminait
# sur un `if [ $? -eq 0 ] ... else echo "Backup failed!"` qui AFFICHAIT l'echec
# sans sortir en erreur : son code de retour etait celui du echo, donc 0, quoi
# qu'il arrive. Et son propre test etait faux, car $? apres un `docker exec bash
# -c "mariadb-dump ... | gzip > f"` est celui de gzip, pas du dump.
#
# Les deux sont corriges cote tmdb-front (backupvaugouindb-common.sh : pipefail,
# vrais codes de retour, verification de la taille et du marqueur de fin). On
# verifie quand meme ici, pour deux raisons : la copie deployee sur le VPS peut
# etre en retard sur le depot, et celui qui commande une sauvegarde ne devrait
# pas dependre de la rigueur de celui qui l'execute.
#
# Verification, dans cet ordre : code de retour, absence de "Backup failed!"
# dans la sortie, puis TAILLE REELLE du fichier produit, relue dans le
# conteneur. C'est la seule des trois qui distingue une sauvegarde d'une
# sauvegarde vide.
#
# EN CAS D'ECHEC de la sauvegarde, le marqueur n'est PAS ecrit. Le passage
# suivant reessaiera donc, jusqu'a reussir ou jusqu'a ce que le lancement du run
# suivant efface le volume partage. Un echec silencieux est ainsi impossible.
#
# USAGE
#   ./backup-after-run.sh              # marque le lot si sa sauvegarde de fin de chaine existe
#   ./backup-after-run.sh --dump       # dump complet tout de suite (le filet)
#   ./backup-after-run.sh --wait       # attend d'abord la fin du conteneur en cours
#   ./backup-after-run.sh --force      # refait meme si ce lot est deja marque
#   ./backup-after-run.sh --dry-run    # dit ce qu'il ferait, sans rien faire
#
# APPEL AUTOMATIQUE. run-if-new-dump.sh l'appelle a chaque passage horaire, avant
# de verifier le dump : la sauvegarde du run precedent part donc toujours AVANT
# que le run suivant ne commence a modifier la base. Rien a ajouter dans cron.
#
# Pour le lancer separement malgre tout, par exemple a une heure creuse :
#   47 5 * * * /home/debian/docker/wikidata-crawler/backup-after-run.sh >> \
#              /home/debian/docker/wikidata-crawler/backup-after-run.log 2>&1
# =============================================================================

set -uo pipefail

# cron demarre avec un PATH minimal, qui ne contient pas toujours docker. On
# COMPLETE le PATH herite au lieu de l'ecraser, pour que le script reste
# executable ailleurs que sur le VPS (bancs d'essai, autre machine).
PATH="${PATH:-}:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
export PATH

# Les trois chemins sont surchargeables par l'environnement : c'est ce qui permet
# de faire tourner le script hors du VPS sans toucher a ses valeurs par defaut.
STACK="${STACK_DIR:-/home/debian/docker/wikidata-crawler}"
SHARED="${SHARED_DIR:-/home/debian/docker/shared_data/wikidata-crawler}"
CONTENEUR=wikidata-crawler
SENTINELLE="$SHARED/last_successful_run.json"
MARQUEUR="$STACK/.last-backup-batch"
VERROU=/tmp/backup-after-run.lock

# Le script de sauvegarde, dans docker/tools depuis le 2026-08-31 (il vivait
# avant dans la pile damp-vaugouin-com). Surchargeable par l'environnement pour
# les tests, ou le jour ou il redemenage.
SCRIPT_SAUVEGARDE="${BACKUP_SCRIPT:-/home/debian/docker/tools/backupvaugouindb.sh}"

# Plancher de taille du .gz produit, en octets. Un dump complet de vaugouindb
# compresse pese des centaines de Mo ; 1 Mo est donc tres en dessous du normal et
# tres au-dessus d'un fichier vide ou tronque des les premieres tables.
TAILLE_MINIMALE="${TAILLE_MINIMALE:-1048576}"

ATTENDRE=0
DUMP=0
FORCER=0
DRY_RUN=0
for argument in "$@"; do
  case "$argument" in
    --wait)    ATTENDRE=1 ;;
    --dump)    DUMP=1 ;;
    --force)   FORCER=1 ;;
    --dry-run) DRY_RUN=1 ;;
    *) echo "ERREUR : argument inconnu '$argument'. Voir l'en-tete du script."; exit 2 ;;
  esac
done

# --------------------------------------------------------------------------
# VERROU : une seule sauvegarde a la fois. Une sauvegarde complete peut durer
# plus longtemps que l'heure qui separe deux passages ; sans verrou, le passage
# suivant en lancerait une seconde par-dessus.
# --------------------------------------------------------------------------
# flock absent et verrou deja pris se ressemblent : `! flock` est vrai dans les
# deux cas, d'ou le test separe.
if ! command -v flock >/dev/null 2>&1; then
  echo "ERREUR : flock introuvable (paquet util-linux). On s'arrete."
  exit 2
fi
exec 8>"$VERROU" || { echo "ERREUR : verrou $VERROU inaccessible."; exit 2; }
if ! flock -n 8; then
  echo "$(date -u '+%Y-%m-%d %H:%M:%S UTC') : une sauvegarde est deja en cours, on passe."
  exit 0
fi

# --------------------------------------------------------------------------
# --wait : attendre la fin du conteneur avant de decider.
# Sans cette option, un conteneur en cours signifie simplement qu'il n'y a rien a
# faire : la sentinelle du run precedent a deja ete traitee, celle du run en
# cours n'existe pas encore.
# --------------------------------------------------------------------------
if [ -n "$(docker ps -q -f name="^${CONTENEUR}$" 2>/dev/null)" ]; then
  if [ "$ATTENDRE" = "1" ]; then
    echo "Le crawler tourne. Attente de sa fin (trois a quatre jours pour un run complet) ..."
    CODE_CONTENEUR=$(docker wait "$CONTENEUR" 2>/dev/null)
    echo "Conteneur termine, code de retour ${CODE_CONTENEUR:-inconnu}."
    if [ "${CODE_CONTENEUR:-1}" != "0" ]; then
      echo "Le run a echoue : pas de sauvegarde. Voir la variable serveur"
      echo "strwikidatacrawlerlasterror pour la cause."
      exit 1
    fi
  else
    echo "Le crawler tourne, sa sentinelle n'existera qu'a la fin. Rien a faire."
    echo "(--wait pour attendre sa fin et sauvegarder dans la foulee.)"
    exit 0
  fi
fi

# --------------------------------------------------------------------------
# La sentinelle : y a-t-il un run reussi ?
# --------------------------------------------------------------------------
if [ ! -f "$SENTINELLE" ]; then
  echo "Aucune sentinelle de run reussi ($SENTINELLE). Rien a sauvegarder."
  exit 0
fi

lire_champ() {
  # Extrait une valeur de chaine du JSON d'une ligne, sans jq (absent du VPS).
  sed -nE "s/.*\"$1\"[[:space:]]*:[[:space:]]*\"([^\"]*)\".*/\1/p" "$SENTINELLE"
}

STATUT=$(lire_champ status)
LOT=$(lire_champ import_batch_id)
FIN=$(lire_champ finished_at)

if [ "$STATUT" != "SUCCESS" ]; then
  echo "La sentinelle ne porte pas SUCCESS (statut lu : '${STATUT:-vide}'). Rien a faire."
  exit 0
fi
if [ -z "$LOT" ]; then
  echo "ERREUR : sentinelle illisible, IMPORT_BATCH_ID introuvable dans $SENTINELLE :"
  cat "$SENTINELLE"
  exit 2
fi

DEJA_FAIT=""
[ -f "$MARQUEUR" ] && DEJA_FAIT=$(cat "$MARQUEUR" 2>/dev/null)

if [ "$LOT" = "$DEJA_FAIT" ] && [ "$FORCER" = "0" ]; then
  echo "Le lot $LOT a deja ete sauvegarde. Rien a faire (--force pour refaire)."
  exit 0
fi

# --------------------------------------------------------------------------
# Passage normal : la sauvegarde de fin de chaine de ce lot existe-t-elle ?
# tools/pv8-refresh-export.sh ecrit ready.json en dernier, une fois le dump
# complet et l'archive Chroma verifies : sa presence pour ce lot suffit.
# --------------------------------------------------------------------------
EXPORT_PRET="${PV8_READY_JSON:-/home/debian/docker/shared_data/pv8-refresh/ready.json}"
if [ "$DUMP" = "0" ]; then
  LOT_EXPORTE=$(sed -nE 's/.*"batch"[[:space:]]*:[[:space:]]*"([^"]*)".*/\1/p' "$EXPORT_PRET" 2>/dev/null | head -1)
  if [ "$LOT_EXPORTE" != "$LOT" ]; then
    echo "Lot $LOT : sauvegarde de fin de chaine pas encore faite (ready.json : '${LOT_EXPORTE:-absent}'). On attend."
    exit 0
  fi
  FICHIER=$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); f=[x for x in d["files"] if x["kind"]=="dump"][0]; print(f["name"]); print(f["bytes"])' "$EXPORT_PRET" 2>/dev/null)
  TAILLE=$(printf '%s\n' "$FICHIER" | sed -n 2p)
  FICHIER=$(printf '%s\n' "$FICHIER" | sed -n 1p)
  if [ "$DRY_RUN" = "1" ]; then
    echo "--dry-run : le lot $LOT a sa sauvegarde de fin de chaine (${FICHIER:-?}). J'ecrirais '$LOT' dans $MARQUEUR."
    exit 0
  fi
  echo "$LOT" > "$MARQUEUR"
  echo "=== $(date -u '+%Y-%m-%d %H:%M:%S UTC') : lot $LOT sauvegarde en fin de chaine (${FICHIER:-?}, ${TAILLE:-?} octets) ==="
else

# --------------------------------------------------------------------------
# --dump : sauvegarde complete tout de suite.
# --------------------------------------------------------------------------
if [ ! -f "$SCRIPT_SAUVEGARDE" ]; then
  echo "ERREUR : script de sauvegarde introuvable : $SCRIPT_SAUVEGARDE"
  echo "Corriger le chemin dans ce script, ou passer BACKUP_SCRIPT=... dans"
  echo "l'environnement. Le marqueur n'est pas ecrit : le passage suivant"
  echo "reessaiera."
  exit 2
fi

echo "=== $(date -u '+%Y-%m-%d %H:%M:%S UTC') : sauvegarde de la base ==="
echo "  lot termine    : $LOT"
echo "  fin du run     : ${FIN:-?}"
echo "  script appele  : $SCRIPT_SAUVEGARDE"

if [ "$DRY_RUN" = "1" ]; then
  echo "--dry-run : je m'arrete ici. J'aurais execute le script ci-dessus,"
  echo "puis ecrit '$LOT' dans $MARQUEUR."
  exit 0
fi

# Depuis son propre repertoire : un script de pile suppose souvent y trouver son
# .env ou son docker-compose.yml. La sortie est capturee pour etre relue plus
# bas, et reaffichee telle quelle pour rester dans le journal.
SORTIE=$( cd "$(dirname "$SCRIPT_SAUVEGARDE")" && bash "$SCRIPT_SAUVEGARDE" 2>&1 )
CODE=$?
printf '%s\n' "$SORTIE" | sed 's/^/  /'

echouer() {
  echo "ERREUR : $1"
  echo "Le marqueur n'est pas ecrit, le passage suivant reessaiera."
  exit 2
}

[ "$CODE" -ne 0 ] && echouer "le script de sauvegarde a rendu le code $CODE."
if printf '%s' "$SORTIE" | grep -qiE 'Backup failed|^Error:'; then
  echouer "le script de sauvegarde signale un echec dans sa sortie."
fi

# Verification de la taille : la seule qui distingue une vraie sauvegarde d'un
# .gz vide. On relit le chemin et le conteneur dans la ligne de confirmation
# (« File saved as /backups/x.sql.gz in container y. »).
FICHIER=$(printf '%s' "$SORTIE" | sed -nE 's|.*File saved as ([^ ]+) in container ([^ ]+)$|\1|p' | tail -1)
BASE_CONTENEUR=$(printf '%s' "$SORTIE" | sed -nE 's|.*File saved as ([^ ]+) in container ([^ ]+)$|\2|p' | tail -1)
BASE_CONTENEUR="${BASE_CONTENEUR%.}"

if [ -z "$FICHIER" ] || [ -z "$BASE_CONTENEUR" ]; then
  # Sortie inattendue : on ne peut pas verifier, mais rien ne prouve un echec.
  # On accepte en le disant, plutot que de bloquer la chaine sur une phrase qui
  # a change de forme.
  echo "AVERTISSEMENT : impossible de relire le chemin du fichier dans la sortie."
  echo "Taille non verifiee. Sauvegarde consideree comme reussie."
else
  TAILLE=$(docker exec "$BASE_CONTENEUR" stat -c %s "$FICHIER" 2>/dev/null)
  case "$TAILLE" in
    ''|*[!0-9]*) echouer "fichier $FICHIER introuvable dans le conteneur $BASE_CONTENEUR." ;;
  esac
  if [ "$TAILLE" -lt "$TAILLE_MINIMALE" ]; then
    echouer "$FICHIER ne pese que $TAILLE octets (plancher : $TAILLE_MINIMALE). Dump tronque ou vide."
  fi
  echo "  fichier verifie : $FICHIER, $TAILLE octets, dans $BASE_CONTENEUR"
fi

echo "$LOT" > "$MARQUEUR"
echo "=== $(date -u '+%Y-%m-%d %H:%M:%S UTC') : sauvegarde terminee pour le lot $LOT ==="
fi

# --------------------------------------------------------------------------
# A LANCER ENSUITE, A LA MAIN (demande de Philippe du 2026-12-01). Les chargements
# d'autres depots qui lisent les tables Wikidata et doivent repasser apres chaque
# import, quand ils ecrivent des tables T2S ou font de la DDL : c'est Philippe qui
# les lance (runsqlvaugouindb.sh), pas ce script. Repris dans le message Discord.
# Vide depuis le 2026-12-13 : migration-t2s-songs.sql, seul inscrit, est remplace
# par le process 77 de tmdb-movie-preprocess, qui tourne a chaque run de 01:00 et
# donc avant la sauvegarde de fin de chaine. Le relancer a la main ecraserait les
# tables du process 77 avec l'ancien chargement, sans les interpretes.
# --------------------------------------------------------------------------
A_LANCER_ENSUITE=()
if [ "${#A_LANCER_ENSUITE[@]}" -gt 0 ]; then
  echo "A lancer ensuite, a la main :"
  for COMMANDE in "${A_LANCER_ENSUITE[@]}"; do
    echo "  $COMMANDE"
  done
fi

# --------------------------------------------------------------------------
# NOTIFICATION DISCORD (demande de Philippe du 2026-11-08). C'est le moment qu'il
# attend pour lancer ses campagnes d'evaluation : le run est fini ET la base est
# copiee. Placee apres l'ecriture du marqueur, elle part donc une fois par lot.
#
# L'URL du webhook vit dans $STACK/.discord-webhook (une ligne, hors git, 600),
# pas dans .env : .env est passe au conteneur, qui n'a pas a la connaitre.
# Fichier absent : rien n'est envoye, on le dit dans le journal. Un echec d'envoi
# ne fait pas echouer la sauvegarde, qui est faite.
# --------------------------------------------------------------------------
WEBHOOK_FICHIER="${DISCORD_WEBHOOK_FILE:-$STACK/.discord-webhook}"
if [ -s "$WEBHOOK_FICHIER" ]; then
  WEBHOOK_URL=$(head -1 "$WEBHOOK_FICHIER" | tr -d '[:space:]')
  MESSAGE="**Lot Wikidata traite de bout en bout, base sauvegardee.** Les evaluations peuvent partir.\\nLot : ${LOT}\\nFin du run : ${FIN:-?}\\nSauvegarde : ${FICHIER:-?} (${TAILLE:-?} octets)"
  if [ "${#A_LANCER_ENSUITE[@]}" -gt 0 ]; then
    MESSAGE="${MESSAGE}\\nA lancer ensuite :"
    for COMMANDE in "${A_LANCER_ENSUITE[@]}"; do
      MESSAGE="${MESSAGE}\\n\`${COMMANDE}\`"
    done
  fi
  # Les valeurs viennent de la sentinelle et de la sortie du script de sauvegarde :
  # on echappe les guillemets pour garder un JSON valide (les \n sont voulus).
  MESSAGE_JSON=$(printf '%s' "$MESSAGE" | sed -e 's/"/\\"/g')
  if curl -fsS -m 20 -H 'Content-Type: application/json' \
       -d "{\"content\": \"${MESSAGE_JSON}\"}" "$WEBHOOK_URL" >/dev/null; then
    echo "  notification Discord envoyee."
  else
    echo "AVERTISSEMENT : l'envoi de la notification Discord a echoue."
  fi
else
  echo "  pas de $WEBHOOK_FICHIER : aucune notification Discord envoyee."
fi
