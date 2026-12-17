#!/usr/bin/env sh
# Verifica el entorno de SENTINEL-D en Ubuntu sin instalar nada ni tocar el firewall.
# Uso: sh scripts/check-env.sh [config/local.conf]   Código 0 si no falta nada obligatorio, 1 si falta algo.
cd "$(dirname "$0")/.." || exit 1
missing=0
report() { printf '%-6s %-28s %s\n' "$1" "$2" "$3"; [ "$1" = FALTA ] && missing=$((missing + 1)); return 0; }
at_least() { # at_least "X.Y" maj min
    maj=$(echo "$1" | cut -d. -f1); min=$(echo "$1" | cut -d. -f2)
    [ "$maj" -gt "$2" ] 2>/dev/null || { [ "$maj" -eq "$2" ] 2>/dev/null && [ "$min" -ge "$3" ] 2>/dev/null; }
}

if [ -x .venv/bin/python ]; then py=.venv/bin/python; elif command -v python3 >/dev/null 2>&1; then py=python3; else py=; fi
if [ -n "$py" ]; then
    v=$($py -c 'import sys;print("%d.%d.%d" % sys.version_info[:3])')
    if at_least "$v" 3 12; then report OK 'Python >= 3.12' "$v ($py)"; else report FALTA 'Python >= 3.12' "encontrado $v"; fi
    case "$v" in 3.12.*) ;; *) report AVISO 'Python 3.12 para IA' "la IA se validó con 3.12; encontrado $v";; esac
    for mod in numpy cv2; do
        if mv=$($py -c "import $mod;print($mod.__version__)" 2>/dev/null); then report OK "modulo $mod" "$mv"
        else report FALTA "modulo $mod" "python3 -m venv .venv && .venv/bin/pip install -r requirements.txt"; fi
    done
else report FALTA 'Python >= 3.12' 'no encontrado'; fi

if command -v javac >/dev/null 2>&1; then
    jv=$(javac -version 2>&1)
    tmp=$(mktemp -d)
    echo 'class R {}' > "$tmp/R.java"
    if javac --release 21 -d "$tmp" "$tmp/R.java" 2>/dev/null; then report OK 'javac --release 21' "$jv"
    else report FALTA 'javac --release 21' "$jv no admite release 21 (sudo apt install openjdk-21-jdk-headless)"; fi
    rm -rf "$tmp"
else report FALTA 'javac --release 21' 'JDK no encontrado (sudo apt install openjdk-21-jdk-headless)'; fi
if [ -f build/java/Node.class ]; then report OK build/java compilado; else report AVISO build/java 'ejecutar sh nodes/java/build.sh'; fi

if command -v go >/dev/null 2>&1; then
    gv=$(go version)
    g=$(echo "$gv" | sed -n 's/.*go\([0-9][0-9]*\.[0-9][0-9]*\).*/\1/p')
    if at_least "$g" 1 23; then report OK 'Go >= 1.23' "$gv"; else report FALTA 'Go >= 1.23' "$gv"; fi
else report FALTA 'Go >= 1.23' 'no encontrado (instalación manual desde go.dev/dl)'; fi

if command -v git >/dev/null 2>&1; then report OK git "$(git --version)"; else report AVISO git 'no encontrado'; fi

if [ -n "${1:-}" ] && [ -n "$py" ]; then
    if out=$($py -m nodes.python.config dump-local "$1" 2>&1); then report OK 'configuracion local' "$(echo "$out" | head -3 | tr '\n' ' ')"
    else report FALTA 'configuracion local' "$out"; fi
fi

if command -v ss >/dev/null 2>&1; then
    busy=$(ss -ltnH 2>/dev/null | awk '{print $4}' | sed 's/.*://' | sort -u | \
        awk '($1>=9101&&$1<=9103)||($1>=9201&&$1<=9204)||($1>=9301&&$1<=9304)||($1>=9401&&$1<=9404)||($1>=9501&&$1<=9504)||($1>=9601&&$1<=9603)||$1==8080' | tr '\n' ' ')
    if [ -z "$busy" ]; then report OK 'puertos del proyecto' 'libres (91xx-96xx, 8080)'; else report AVISO 'puertos ocupados' "$busy"; fi
else report AVISO 'puertos del proyecto' 'ss no disponible'; fi

echo 'Nota: este script no instala nada ni modifica el firewall (ufw); abrir puertos es una acción manual documentada.'
if [ "$missing" -gt 0 ]; then echo "Faltan $missing requisitos."; exit 1; fi
echo 'Entorno completo.'
