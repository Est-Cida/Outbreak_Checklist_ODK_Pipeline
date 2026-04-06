#!/usr/bin/env bash
# setup.sh  –  create the virtual environment and install all dependencies.
# Run once before first use:
#   bash setup.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_DIR="$SCRIPT_DIR/.venv"

echo "▸ Creating virtual environment at $VENV_DIR"
python3 -m venv "$VENV_DIR"

echo "▸ Upgrading pip"
"$VENV_DIR/bin/pip" install --quiet --upgrade pip

echo "▸ Installing dependencies"
"$VENV_DIR/bin/pip" install --quiet -r "$SCRIPT_DIR/requirements.txt"

echo ""
echo "✔  Setup complete."
echo ""
echo "Next steps:"
echo "  1. Copy .env.example to .env and fill in your credentials:"
echo "       cp .env.example .env && nano .env"
echo ""
echo "  2. Run the pipeline once to test:"
echo "       .venv/bin/python run.py --once"
echo ""
echo "  3. Start the daily scheduler:"
echo "       .venv/bin/python run.py"
echo ""
echo "  For Windows use .venv\\Scripts\\python.exe instead of .venv/bin/python"
