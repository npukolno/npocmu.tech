#!/bin/sh
# quick-local for macOS / Linux:   curl -fsSL https://npocmu.tech/quick-local/install.sh | sh
# Installs a `quick-local` command; later just run: quick-local [folder]   (updates itself on start)
set -e
DIR="$HOME/.cache/quick-local"; BIN="$HOME/.local/bin"
command -v uv >/dev/null 2>&1 || { curl -LsSf https://astral.sh/uv/install.sh | sh; export PATH="$BIN:$PATH"; }
mkdir -p "$DIR" "$BIN"
for URL in ${QUICK_LOCAL_URL:-https://npocmu.tech/quick-local/quick_local.py https://raw.githubusercontent.com/npukolno/npocmu.tech/main/quick-local/quick_local.py}; do
    curl -fsSL "$URL" -o "$DIR/quick_local.py.new" && mv "$DIR/quick_local.py.new" "$DIR/quick_local.py" && break
done
[ -f "$DIR/quick_local.py" ] || { echo "  could not download quick-local; check your internet connection"; exit 1; }
cat > "$BIN/quick-local" <<WRAP
#!/bin/sh
# quick-local [folder] [flags]   |   quick-local update
[ "\$1" = "update" ] && exec "$(command -v uv)" run "$DIR/quick_local.py" --update
case "\$1" in ""|-*) exec "$(command -v uv)" run "$DIR/quick_local.py" "\$PWD" "\$@";; esac
exec "$(command -v uv)" run "$DIR/quick_local.py" "\$@"
WRAP
chmod +x "$BIN/quick-local"
echo "  installed: quick-local   (next time just run: quick-local ~/projects/myapp)"
case ":$PATH:" in *":$BIN:"*) ;; *) echo "  note: add $BIN to PATH, or run $BIN/quick-local";; esac
# under `curl | sh` stdin is the script itself; give the TUI the terminal back
if [ -t 1 ] && [ -r /dev/tty ]; then exec "$BIN/quick-local" "${1:-$PWD}" < /dev/tty; fi
exec "$BIN/quick-local" "${1:-$PWD}"
