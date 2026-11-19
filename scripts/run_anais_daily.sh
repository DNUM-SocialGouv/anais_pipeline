#!/bin/bash
# Pipeline ANAIS quotidienne (cron) :
#   1. Récupération + déchiffrement des fichiers d'input Staging depuis le SFTP
#   2. Exécution de Staging (DuckDB + dbt)
#   3. Copie de la base Staging vers Helios
#   4. Exécution de Helios + dépôt des exports sur le SFTP
# Chaque étape est relancée jusqu'à 3 fois en cas d'échec.

set -Eeuo pipefail
trap 'echo "ERROR at line $LINENO - command: $BASH_COMMAND"' ERR

export HOME="${ANAIS_HOME:-/home/thoude}"
export PATH="$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin"

STAGING_DIR="${STAGING_DIR:-$HOME/anais_staging}"
HELIOS_DIR="${HELIOS_DIR:-$HOME/anais_helios}"
LOG_DIR="${LOG_DIR:-$HOME/logs/anais}"

mkdir -p "$LOG_DIR"
exec >> "$LOG_DIR/anais_daily_cron.log" 2>&1

run_with_retry() {
  local max_attempts=3
  local attempt=1

  until "$@"; do
    echo "Attempt $attempt failed: $*"
    if [ "$attempt" -ge "$max_attempts" ]; then
      echo "All attempts failed: $*"
      return 1
    fi
    attempt=$((attempt + 1))
    echo "Retrying in 10 seconds..."
    sleep 10
  done
}

echo "============================================================"
echo "$(date '+%Y-%m-%d %H:%M:%S') START anais daily pipeline"
echo "============================================================"

# Charge le profil si nécessaire pour uv / variables d'environnement
if [ -f "$HOME/.profile" ]; then
  . "$HOME/.profile"
fi

# Charge le .env (SFTP_*, GPG_PASSPHRASE_*)
set -a
source "$STAGING_DIR/.env"
set +a

# Etape 1 : téléchargement SFTP + déchiffrement GPG des inputs Staging
cd "$STAGING_DIR"
run_with_retry uv run -m pipeline.utils.input_files --input-dir input/staging --clean

# Etape 2 : exécution de Staging
cd "$STAGING_DIR"
run_with_retry uv run -m pipeline.run_local_with_sftp --env local --profile Staging

# Etape 3 : copie de la base Staging vers Helios
mkdir -p "$HELIOS_DIR/data/staging"
cp -f "$STAGING_DIR/data/staging/duckdb_database.duckdb" \
      "$HELIOS_DIR/data/staging/duckdb_database.duckdb"

# Etape 4 : exécution de Helios + dépôt SFTP
cd "$HELIOS_DIR"
run_with_retry uv run -m pipeline.run_local_with_sftp --env local --profile Helios --use-sftp

echo "============================================================"
echo "$(date '+%Y-%m-%d %H:%M:%S') END anais pipeline SUCCESS"
echo "============================================================"
