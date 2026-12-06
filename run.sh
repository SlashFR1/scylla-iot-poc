#!/usr/bin/env bash
set -e

cd "$(dirname "$0")"

if [ ! -d ".venv" ]; then
  echo "Création de l'environnement virtuel Python (.venv)..."
  python3 -m venv .venv
fi

echo "Installation / vérification des dépendances..."
.venv/bin/pip install -q -r requirements.txt

echo ""
echo "Démarrage de ScyllaDB IoT Pulse (Mode 100% Python, sans Docker)"
echo "  Dashboard : http://127.0.0.1:8000"
echo "  Tutoriel  : http://127.0.0.1:8000/tuto"
echo "  Swagger   : http://127.0.0.1:8000/docs"
echo ""

exec .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000 --reload
