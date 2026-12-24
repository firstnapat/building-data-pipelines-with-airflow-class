#!/usr/bin/env bash
# Prepare folders and .env before the first `docker compose up`.
# Safe to run again: values already in .env are kept.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p dags logs plugins config
touch .env

add_if_missing() {
  if ! grep -q "^$1=" .env; then
    # start on a new line even if the file does not end with one
    if [[ -s .env && -n "$(tail -c1 .env)" ]]; then echo >> .env; fi
    echo "$1=$2" >> .env
    echo "added $1 to .env"
  fi
}

case "$(uname -s)" in
  Linux) uid="$(id -u)" ;;
  *)     uid=50000 ;;
esac
# never run Airflow as root
if [[ "$uid" == 0 ]]; then uid=50000; fi

add_if_missing AIRFLOW_UID "$uid"
add_if_missing FERNET_KEY "$(openssl rand -base64 32 | tr '+/' '-_')"

# Codespaces serves port 8080 on its own domain. Without base_url, the login page can
# answer "Invalid or unsafe next URL". env_file in docker-compose.yaml passes this on.
if [[ -n "${CODESPACE_NAME:-}" ]]; then
  domain="${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN:-app.github.dev}"
  add_if_missing AIRFLOW__API__BASE_URL "https://${CODESPACE_NAME}-8080.${domain}"
fi

echo "Ready. Next: docker compose up airflow-init && docker compose up -d"
