#!/bin/bash
# =============================================================================
# Lance le crawler UNIQUEMENT si Wikimedia a publie un nouveau dump.
# =============================================================================
#
# POURQUOI. Le dump JSON de Wikidata demarre le lundi mais met environ quatre
# jours a se generer, et `latest-all.json.bz2` n'est rafraichi qu'a la fin. Lancer
# entre les deux re-telecharge le dump PRECEDENT sous un nouvel identifiant de
# batch et re-ingere des donnees deja presentes. C'est arrive le 2026-08-03 :
# 3 jours 18 heures de VPS pour un resultat identique au chiffre pres, sans que
# rien ne le signale puisque le run etait un succes.
#
# La procedure de lancement efface d'abord le volume partage, donc au moment ou
# l'on se poserait la question il est deja trop tard pour comparer. Ce script
# inverse l'ordre : il verifie AVANT, et n'efface que s'il y a du neuf.
#
# CE QU'IL FAIT, dans cet ordre, et seulement si le dump est nouveau :
#   0. marque le lot precedent comme sauvegarde si sa sauvegarde de fin de chaine
#      existe (backup-after-run.sh ; le dump lui-meme part de
#      tools/pv8-refresh-export.sh depuis le 2026-12-13) ;
#   0b. si le dump est nouveau et que le lot precedent n'a toujours pas de
#      sauvegarde, en fait une complete tout de suite (backup-after-run.sh --dump) :
#      le nouveau run va modifier la base pendant trois jours et effacer la
#      sentinelle, la sauvegarde de fin de chaine de ce lot n'aurait plus lieu ;
#   1. verifie, dans un conteneur jetable, sans telecharger un octet ;
#   2. ecrit un nouvel IMPORT_BATCH_ID dans .env (l'ancien est sauvegarde) ;
#   3. vide /home/debian/docker/shared_data/wikidata-crawler ;
#   4. lance ./wikidata-crawler.sh, qui reconstruit l'image et part sur 101.
#
# DEUX GARDES, pour qu'il puisse tourner toutes les heures sans surveillance :
#   1. un verrou flock : une seule execution a la fois ;
#   2. si le conteneur wikidata-crawler tourne, on sort immediatement, sans meme
#      interroger Wikimedia. Un run dure trois a quatre jours, et pendant ce temps
#      l'ancre de comparaison est instable : l'etape 101 a deja telecharge le
#      nouveau dump mais n'a pas encore enregistre sa taille. Verifier la serait au
#      mieux inutile, au pire destructeur, puisque relancer effacerait le volume
#      partage sous les pieds du run en cours.
#
# USAGE
#   ./run-if-new-dump.sh              # verifie, et lance s'il y a du neuf
#   ./run-if-new-dump.sh --dry-run    # verifie et dit ce qu'il ferait, sans agir
#
# CRON, toutes les heures a la minute 17, decalee du haut de l'heure ou tout le
# monde interroge Wikimedia en meme temps. Une verification coute une requete HEAD,
# et 167 fois sur 168 elle ne fait rien.
#   17 * * * * /home/debian/docker/wikidata-crawler/run-if-new-dump.sh >> \
#              /home/debian/docker/wikidata-crawler/run-if-new-dump.log 2>&1
#
# Les journaux du run NE partent PAS dans ce fichier : wikidata-crawler.sh ne suit
# les journaux du conteneur que devant un terminal, sans quoi la tache cron
# resterait vivante trois jours a ecrire des giga-octets. Les suivre a la main :
#   docker logs -f wikidata-crawler
# =============================================================================

# Switched off by off.sh, back on with on.sh: the flag file CRON_OFF next to this script makes
# every cron tick exit here. The script keeps its name, so the git clone stays clean.
if [ -f "$(dirname "$(readlink -f "$0")")/CRON_OFF" ]; then
    echo "CRON_OFF present: run-if-new-dump switched off (bash on.sh to switch it back on)."
    exit 0
fi

set -uo pipefail

# cron demarre avec un PATH minimal, qui ne contient pas toujours docker.
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
export PATH

STACK=/home/debian/docker/wikidata-crawler
SHARED=/home/debian/docker/shared_data/wikidata-crawler
IMAGE=wikidata-crawler-python-app
CONTENEUR=wikidata-crawler
VERROU=/tmp/run-if-new-dump.lock

DRY_RUN=0
[ "${1:-}" = "--dry-run" ] && DRY_RUN=1

cd "$STACK" || { echo "ERREUR : $STACK introuvable."; exit 2; }

# --------------------------------------------------------------------------
# GARDE 1 : une seule execution a la fois.
# Le verrou protege la fenetre entre la verification et le demarrage du
# conteneur : deux executions simultanees pourraient toutes deux conclure « dump
# nouveau » et lancer deux crawlers sur le meme volume partage. -n = ne pas
# attendre, sortir tout de suite : une execution horaire n'a aucune raison de
# faire la queue.
# --------------------------------------------------------------------------
# flock absent et verrou deja pris se ressemblent : `! flock` est vrai dans les
# deux cas. Sans ce test, un flock manquant ferait taire le script pour toujours,
# sous un message qui accuserait une execution concurrente inexistante.
if ! command -v flock >/dev/null 2>&1; then
  echo "ERREUR : flock introuvable (paquet util-linux). Sans verrou, deux executions"
  echo "simultanees pourraient lancer deux crawlers sur le meme volume. On s'arrete."
  exit 2
fi
exec 9>"$VERROU" || { echo "ERREUR : verrou $VERROU inaccessible."; exit 2; }
if ! flock -n 9; then
  echo "$(date -u '+%Y-%m-%d %H:%M:%S UTC') : une autre execution est en cours, on passe."
  exit 0
fi

echo "=== $(date -u '+%Y-%m-%d %H:%M:%S UTC') : verification du dump Wikidata ==="

# --------------------------------------------------------------------------
# GARDE 2 : ne rien verifier pendant que le crawler tourne.
# Un run dure trois a quatre jours. Pendant ce temps l'ancre de comparaison est
# instable : l'etape 101 a deja telecharge le nouveau dump mais n'a pas encore
# enregistre sa taille, et le volume partage se remplit. Une verification dans
# cette fenetre pourrait conclure « nouveau dump » et relancer par-dessus le run
# en cours, ce qui detruirait ses fichiers de travail. On sort donc sans rien
# faire, silencieusement : c'est le cas normal 99 fois sur 100 apres un depart.
# --------------------------------------------------------------------------
if [ -n "$(docker ps -q -f name="^${CONTENEUR}$" 2>/dev/null)" ]; then
  DEPUIS=$(docker inspect -f '{{.State.StartedAt}}' "$CONTENEUR" 2>/dev/null | cut -c1-19)
  echo "Le crawler tourne deja (demarre le ${DEPUIS:-?}). Rien a faire."
  exit 0
fi

# --------------------------------------------------------------------------
# ALERTE D'ECHEC DISCORD (demande de Philippe du 2026-11-08).
# backup-after-run.sh ne previent qu'apres un run reussi et sauvegarde. Un run en
# echec ne produit pas de sauvegarde, donc pas de message, et l'attente des
# evaluations deviendrait sans fin. Le conteneur est arrete a ce stade (garde 2) :
# on relit le journal du dernier run, tenu par f_runlogged de wikidata-crawler.sh.
#   - derniere ligne « exited with status N », N > 0 : run en echec ;
#   - pas de ligne « exited » du tout : run interrompu (redemarrage du VPS,
#     processus tue), le bloc qui l'aurait ecrite est mort avec lui.
# Le marqueur garde le nom du journal deja signale : une alerte par run, pas une
# par passage horaire. Un envoi rate n'ecrit pas le marqueur et sera retente.
# --------------------------------------------------------------------------
JOURNAL_RUN=$(readlink -f /home/debian/docker/shared_data/logs/wikidata-crawler/latest.log 2>/dev/null)
MARQUEUR_ECHEC="$STACK/.last-failure-notified"
WEBHOOK_FICHIER="${DISCORD_WEBHOOK_FILE:-$STACK/.discord-webhook}"
if [ -n "$JOURNAL_RUN" ] && [ -f "$JOURNAL_RUN" ] \
   && [ "$(cat "$MARQUEUR_ECHEC" 2>/dev/null)" != "$JOURNAL_RUN" ]; then
  FIN_RUN=$(grep -E '^=== wikidata-crawler exited with status [0-9]+ at ' "$JOURNAL_RUN" | tail -1)
  CODE_RUN=$(printf '%s' "$FIN_RUN" | sed -nE 's/.*exited with status ([0-9]+) at.*/\1/p')
  CAUSE=""
  if [ -z "$FIN_RUN" ]; then
    CAUSE="run interrompu, sans ligne de fin dans le journal"
  elif [ "${CODE_RUN:-0}" != "0" ]; then
    CAUSE="run en echec, code de sortie $CODE_RUN"
  fi
  if [ -n "$CAUSE" ]; then
    echo "ALERTE : $CAUSE ($JOURNAL_RUN)."
    if [ "$DRY_RUN" = "1" ]; then
      echo "--dry-run : j'enverrais l'alerte Discord, sans ecrire $MARQUEUR_ECHEC."
    elif [ -s "$WEBHOOK_FICHIER" ]; then
      # Les dernieres lignes du journal, rendues sures pour une chaine JSON :
      # barres obliques inverses puis guillemets echappes, tabulations en espaces, caracteres de controle
      # retires, lignes jointes par \n. 6 lignes de 120 caracteres, meme doublees par
      # l'echappement, restent sous la limite de 2000 caracteres de Discord.
      EXTRAIT=$(grep -vE '^=== wikidata-crawler ' "$JOURNAL_RUN" | tail -n 6 | cut -c1-120 \
        | tr '\t' ' ' | tr -d '\000-\010\013-\037' | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' | sed ':a;N;$!ba;s/\n/\\n/g')
      MESSAGE="**wikidata-crawler : ${CAUSE}.** Pas de sauvegarde, les evaluations attendent.\\nJournal : ${JOURNAL_RUN}\\nCause en base : variable strwikidatacrawlerlasterror\\n\`\`\`\\n${EXTRAIT}\\n\`\`\`"
      WEBHOOK_URL=$(head -1 "$WEBHOOK_FICHIER" | tr -d '[:space:]')
      if curl -fsS -m 20 -H 'Content-Type: application/json' \
           -d "{\"content\": \"${MESSAGE}\"}" "$WEBHOOK_URL" >/dev/null; then
        echo "$JOURNAL_RUN" > "$MARQUEUR_ECHEC"
        echo "  alerte Discord envoyee."
      else
        echo "AVERTISSEMENT : l'envoi de l'alerte Discord a echoue, nouvel essai au passage suivant."
      fi
    else
      echo "  pas de $WEBHOOK_FICHIER : aucune alerte Discord envoyee."
    fi
  fi
fi

# --------------------------------------------------------------------------
# MARQUAGE DU LOT SAUVEGARDE, si sa sauvegarde de fin de chaine existe.
# Depuis le 2026-12-13, le dump complet part de tools/pv8-refresh-export.sh, une
# fois finis le crawler, le preprocess et l'embedding-update qui le suivent ;
# backup-after-run.sh ne fait plus que reconnaitre ce dump, ecrire le marqueur
# (condition de la purge ci-dessous) et prevenir sur Discord. Le filet, quand un
# nouveau dump arrive avant cette sauvegarde, est plus bas, juste avant le depart.
# --------------------------------------------------------------------------
if [ -x "$STACK/backup-after-run.sh" ]; then
  if [ "$DRY_RUN" = "1" ]; then
    "$STACK/backup-after-run.sh" --dry-run
  else
    if ! "$STACK/backup-after-run.sh"; then
      echo "AVERTISSEMENT : la sauvegarde a echoue (voir ci-dessus). On continue."
    fi
  fi
else
  echo "AVERTISSEMENT : $STACK/backup-after-run.sh absent ou non executable."
  echo "Aucune sauvegarde ne sera declenchee apres les runs."
fi

# L'image doit exister pour que le guetteur tourne. Sans cache c'est long, avec
# cache c'est instantane, donc on la construit sans condition.
docker build -q -t "$IMAGE" . >/dev/null || { echo "ERREUR : construction de l'image."; exit 2; }

# --------------------------------------------------------------------------
# PURGE APRES SUCCES (WIKIDATA-CRAWLER-030, decision de Philippe du 2026-10-24).
# Un run reussi n'a plus besoin de ses fichiers de travail : le
# dump (environ 100 Go) et les sorties des passes pesaient environ 130 Go sur le
# disque de 630 Go, a cote d'une base de 331 Go, et ont contribue a le remplir
# le 2026-10-20 (incident-2026-10-20-mariadb-disk-full.md, Nestor).
#
# Deux conditions, toutes deux necessaires :
#   1. la sentinelle porte SUCCESS ;
#   2. il reste autre chose que la sentinelle sur le volume.
# DEPUIS LE 2026-12-18 (decision de Philippe), plus d'attente de la sauvegarde.
# Jusque-la, la purge attendait que backup-after-run.sh ait marque le lot comme
# sauvegarde. Mais depuis le 2026-12-13 cette sauvegarde est celle de fin de
# chaine (tools/pv8-refresh-export.sh), qui a besoin d'environ 60 Go libres :
# le 2026-12-18, disque a 97 % (20 Go libres), l'export echouait faute de place
# pendant que ces 130 Go attendaient l'export pour partir. Les fichiers de
# travail ne servent pas a la sauvegarde (elle copie la base, et exclut STG_%) ;
# ils ne serviraient qu'a rejouer les etapes 108 a 115 si la base etait perdue
# avant l'export, et ce cas se paie desormais d'un run complet.
# La sentinelle est gardee : backup-after-run.sh la relit a chaque passage. Le
# guetteur ci-dessous n'a pas besoin du dump : il compare a la variable serveur
# strwikidatacrawlerdumpsize, ecrite par l'etape 101 de chaque run.
#
# Dans un conteneur, comme l'effacement de l'etape 3 : pass1, pass2 et
# item_cache appartiennent a root.
# --------------------------------------------------------------------------
SENTINELLE_RUN="$SHARED/last_successful_run.json"
if [ -f "$SENTINELLE_RUN" ]; then
  STATUT_RUN=$(sed -nE 's/.*"status"[[:space:]]*:[[:space:]]*"([^"]*)".*/\1/p' "$SENTINELLE_RUN")
  LOT_RUN=$(sed -nE 's/.*"import_batch_id"[[:space:]]*:[[:space:]]*"([^"]*)".*/\1/p' "$SENTINELLE_RUN")
  RESTE_TRAVAIL=$(ls -A "$SHARED" 2>/dev/null | grep -vx 'last_successful_run.json' | wc -l)
  if [ "$STATUT_RUN" = "SUCCESS" ] && [ -n "$LOT_RUN" ] && [ "$RESTE_TRAVAIL" -gt 0 ]; then
    if [ "$DRY_RUN" = "1" ]; then
      echo "--dry-run : le lot $LOT_RUN est reussi, j'effacerais ses fichiers de travail :"
      ls -la "$SHARED" 2>/dev/null | tail -n +2 | sed 's/^/    /'
    else
      echo "Lot $LOT_RUN reussi : effacement du dump et des sorties des passes ..."
      df -h "$SHARED" | tail -1 | sed 's/^/  avant : /'
      docker run --rm -v "$SHARED":/shared --entrypoint find "$IMAGE" /shared -mindepth 1 \
        ! -path /shared/last_successful_run.json -delete \
        || echo "AVERTISSEMENT : l'effacement des fichiers de travail a echoue. On continue."
      df -h "$SHARED" | tail -1 | sed 's/^/  apres : /'
    fi
  fi

  # Meme run, meme garde : les tables STG_* du lot ne servent plus a rien (le
  # front ne les lit pas, backupvaugouindb.sh les exclut, l'etape 108 suivante
  # les recharge). TRUNCATE et non DELETE, pour que la place revienne au disque ;
  # le detail est dans truncate_staging.py. Le marqueur evite une connexion a la
  # base a chaque passage horaire une fois le vidage fait.
  MARQUEUR_STAGING="$STACK/.last-staging-truncate-batch"
  if [ "$STATUT_RUN" = "SUCCESS" ] && [ -n "$LOT_RUN" ] \
     && [ "$(cat "$MARQUEUR_STAGING" 2>/dev/null)" != "$LOT_RUN" ]; then
    if [ "$DRY_RUN" = "1" ]; then
      docker run --rm --network=host --env-file .env \
        --entrypoint python "$IMAGE" truncate_staging.py --batch "$LOT_RUN" --dry-run
    else
      df -h "$SHARED" | tail -1 | sed 's/^/  avant vidage du staging : /'
      if docker run --rm --network=host --env-file .env \
           --entrypoint python "$IMAGE" truncate_staging.py --batch "$LOT_RUN"; then
        echo "$LOT_RUN" > "$MARQUEUR_STAGING"
      else
        echo "AVERTISSEMENT : le vidage du staging a echoue ou a ete refuse (voir ci-dessus). On continue."
      fi
      df -h "$SHARED" | tail -1 | sed 's/^/  apres vidage du staging : /'
    fi
  fi
fi

# --------------------------------------------------------------------------
# RUN ARRETE SUR DEMANDE, EN ATTENTE DE REPRISE (WIKIDATA-CRAWLER-036).
# Un run arrete entre deux etapes (fichier STOP_AFTER_STEP, ou
# stop-at-step-boundary.sh) laisse stopped_run.json sur le volume partage. Tant
# qu'il y est, on ne verifie pas le dump : un dump plus recent ferait table rase
# du volume et lancerait un run complet, ce qui detruirait les sorties des passes
# que la reprise attend. La reprise (./wikidata-crawler.sh --start-step N) retire
# le marqueur a son lancement. Pour abandonner le run arrete : supprimer le fichier.
# --------------------------------------------------------------------------
if [ -f "$SHARED/stopped_run.json" ]; then
  echo "Run arrete sur demande, en attente de reprise : $(head -c 300 "$SHARED/stopped_run.json" | tr -d '\n')"
  echo "Rien a faire. Reprendre avec ./wikidata-crawler.sh --start-step N, ou supprimer $SHARED/stopped_run.json pour abandonner."
  exit 0
fi

# 1. Le guetteur. --network=host et --env-file pour joindre la base (il lit la
#    taille du dump traite au dernier run) ; --entrypoint parce que l'image en
#    declare un autre.
docker run --rm --network=host --env-file .env \
  -v "$SHARED":/shared \
  --entrypoint python "$IMAGE" check_new_dump.py
VERDICT=$?

case "$VERDICT" in
  1) echo "Rien a faire : meme dump qu'au dernier run."; exit 0 ;;
  2) echo "Rien a faire : verification impossible (voir ci-dessus)."; exit 2 ;;
  0) : ;;
  *) echo "Rien a faire : code de retour inattendu ($VERDICT)."; exit 2 ;;
esac

BATCH="wikidata_full_$(date -u '+%Y%m%d_%H%M')"

if [ "$DRY_RUN" = "1" ]; then
  echo "--dry-run : je m'arrete ici. J'aurais fait :"
  echo "  backup-after-run.sh --dump (sans effet si le lot precedent est deja sauvegarde)"
  echo "  IMPORT_BATCH_ID=$BATCH dans $STACK/.env"
  echo "  vider $SHARED, soit :"
  echo "      le dump latest-all.json.bz2 (102 Go)"
  echo "      $SHARED/pass1"
  echo "      $SHARED/pass2"
  echo "      $SHARED/item_cache"
  echo "    depuis un conteneur, parce que ces trois repertoires appartiennent a root"
  echo "  ./wikidata-crawler.sh"
  echo
  echo "  Contenu actuel :"
  ls -la "$SHARED" 2>/dev/null | tail -n +2 | sed 's/^/    /'
  exit 0
fi

# 1b. Le lot precedent doit etre sauvegarde avant que le nouveau run touche la
#    base. Normalement c'est fait depuis longtemps (fin de chaine, un jour apres le
#    run) et backup-after-run.sh sort sans rien faire. Sinon (chaine bloquee,
#    export en echec), il fait un dump complet maintenant. S'il echoue, on ne part
#    pas : un nouveau run effacerait la sentinelle, et ce lot ne serait jamais
#    sauvegarde. Le passage suivant reessaiera.
if [ -x "$STACK/backup-after-run.sh" ]; then
  "$STACK/backup-after-run.sh" --dump \
    || { echo "ERREUR : le lot precedent n'est pas sauvegarde et le dump de secours a echoue. Pas de depart."; exit 2; }
fi

# 2. Nouvel identifiant de batch. Sauvegarde datee du .env avant d'y toucher :
#    il porte les identifiants de la base, on ne le modifie pas sans filet.
cp -p .env ".env.bak.$(date -u '+%Y%m%d_%H%M%S')"
if grep -q '^IMPORT_BATCH_ID=' .env; then
  sed -i -E "s|^IMPORT_BATCH_ID=.*|IMPORT_BATCH_ID=${BATCH}|" .env
else
  printf '\nIMPORT_BATCH_ID=%s\n' "$BATCH" >> .env
fi
echo "IMPORT_BATCH_ID = $BATCH"

# 3. Table rase du volume partage : le dump perime ET les sorties des trois
#    passes, /shared/pass1, /shared/pass2 et /shared/item_cache.
#
#    L'EFFACEMENT SE FAIT DANS UN CONTENEUR, et ce n'est pas un principe, c'est une
#    necessite. Ces trois sous-repertoires sont crees par le crawler, qui tourne en
#    root : ils appartiennent donc a root. Or supprimer un fichier depend des droits
#    d'ecriture sur son REPERTOIRE parent, pas sur le fichier lui-meme. L'utilisateur
#    debian peut donc effacer le dump, pose a la racine de $SHARED qui lui appartient,
#    mais PAS le contenu de pass1, pass2 et item_cache. Un `rm -rf` cote hote laisserait
#    silencieusement les sorties des trois passes en place, et pass1 relirait
#    core_entity_ids.txt d'un run precedent.
#
#    find -mindepth 1 -delete vide sans supprimer /shared lui-meme (le point de
#    montage), et -delete implique -depth, donc le contenu part avant les repertoires.
mkdir -p "$SHARED"
echo "Effacement du volume partage (dump, pass1, pass2, item_cache) ..."
docker run --rm -v "$SHARED":/shared --entrypoint find "$IMAGE" /shared -mindepth 1 -delete
if [ $? -ne 0 ]; then
  echo "ERREUR : l'effacement a echoue. On ne lance pas : un run demarre sur des"
  echo "sorties de passes perimees produirait un resultat faux sans le signaler."
  exit 2
fi

RESTE=$(ls -A "$SHARED" 2>/dev/null | wc -l)
if [ "$RESTE" -ne 0 ]; then
  echo "ERREUR : $RESTE entree(s) subsistent dans $SHARED :"
  ls -la "$SHARED"
  exit 2
fi
echo "  volume partage vide, verifie."

# 4. Depart. wikidata-crawler.sh reconstruit l'image, lance en detache et suit
#    les journaux.
echo "Lancement du crawler (environ 3 a 4 jours) ..."
./wikidata-crawler.sh
echo "Conteneur lance. Suivre avec : docker logs -f $CONTENEUR"
echo "Les verifications horaires suivantes sortiront sans rien faire tant qu'il tourne."

