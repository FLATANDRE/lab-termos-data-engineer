#!/usr/bin/env bash
# Gera o arquivo .env com chaves novas (Fernet e JWT). Não sobrescreve um .env existente.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -f .env ]]; then echo ".env já existe; nada a fazer."; exit 0; fi
cp .env.example .env
fernet=$(openssl rand -base64 32 | tr '+/' '-_')
jwt=$(openssl rand -hex 32)
sed -i.bak "s|^FERNET_KEY=.*|FERNET_KEY=${fernet}|; s|^AIRFLOW__API_AUTH__JWT_SECRET=.*|AIRFLOW__API_AUTH__JWT_SECRET=${jwt}|" .env
sed -i.bak "s|^AIRFLOW_UID=.*|AIRFLOW_UID=$(id -u)|" .env
rm -f .env.bak
mkdir -p dags logs plugins config
echo ".env criado."
