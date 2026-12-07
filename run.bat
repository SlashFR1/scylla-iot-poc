@echo off
cd /d "%~dp0"

if not exist ".venv" (
    echo Creation de l'environnement virtuel Python (.venv)...
    python -m venv .venv
)

echo Installation / verification des dependances obligatoires...
.venv\Scripts\pip.exe install -q -r requirements.txt

echo.
echo Demarrage de ScyllaDB IoT Pulse (Mode 100%% Python, sans Docker)
echo   Dashboard : http://127.0.0.1:8000
echo   Tutoriel  : http://127.0.0.1:8000/tuto
echo   Swagger   : http://127.0.0.1:8000/docs
echo.

.venv\Scripts\uvicorn.exe app.main:app --host 127.0.0.1 --port 8000 --reload
