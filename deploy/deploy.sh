#!/usr/bin/env bash
# 把叠号服务器版发布到 VPS（先备份、再覆盖、最后自检）。
# 用法：
#   DEPLOY_HOST=root@<host> DEPLOY_PORT=22 DEPLOY_KEY=~/.ssh/<key> \
#   DOMAIN=<public domain> bash deploy/deploy.sh --build
set -euo pipefail

: "${DEPLOY_HOST:?set DEPLOY_HOST (user@host)}"
DEPLOY_PORT="${DEPLOY_PORT:-22}"
DEPLOY_KEY="${DEPLOY_KEY:-}"
REMOTE_DIR="${REMOTE_DIR:-/opt/maam}"
DOMAIN="${DOMAIN:-}"

cd "$(dirname "$0")/.."
ROOT="$(pwd)"

SSH_BASE=(ssh -p "$DEPLOY_PORT" -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new)
SCP_BASE=(scp -P "$DEPLOY_PORT" -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new)
if [ -n "$DEPLOY_KEY" ]; then
  SSH_BASE+=(-i "$DEPLOY_KEY")
  SCP_BASE+=(-i "$DEPLOY_KEY")
fi

remote() { "${SSH_BASE[@]}" "$DEPLOY_HOST" "$@"; }
push() { "${SCP_BASE[@]}" "$@"; }

if [ "${1:-}" = "--build" ]; then
  echo "==> build frontend"
  npm ci --no-audit --no-fund
  npm run build
  echo "==> build server binary (release)"
  (cd src-tauri && cargo build --release --features server)
fi

BIN="$ROOT/src-tauri/target/release/multi-agent-account-manager"
[ -f "$BIN" ] || { echo "missing $BIN (run with --build)"; exit 1; }

STAMP="$(date +%Y%m%d-%H%M%S)"
echo "==> backup remote $REMOTE_DIR -> /root/maam-backup-$STAMP.tgz"
remote "mkdir -p $REMOTE_DIR/bin $REMOTE_DIR/web $REMOTE_DIR/data && tar czf /root/maam-backup-$STAMP.tgz --exclude=$REMOTE_DIR/data -C $REMOTE_DIR . 2>/dev/null || true"

echo "==> upload binary + web"
cp "$BIN" /root/.hermes/cache/scratch/maam-server
tar czf /root/.hermes/cache/scratch/maam-web.tgz -C "$ROOT" dist
push /root/.hermes/cache/scratch/maam-server "$DEPLOY_HOST:/tmp/maam-server"
push /root/.hermes/cache/scratch/maam-web.tgz "$DEPLOY_HOST:/tmp/maam-web.tgz"
rm -f /root/.hermes/cache/scratch/maam-server /root/.hermes/cache/scratch/maam-web.tgz
remote "set -e; install -m 755 /tmp/maam-server $REMOTE_DIR/bin/maam-server.new && mv $REMOTE_DIR/bin/maam-server.new $REMOTE_DIR/bin/maam-server; rm -rf $REMOTE_DIR/web.new && mkdir -p $REMOTE_DIR/web.new && tar xzf /tmp/maam-web.tgz --strip-components=1 -C $REMOTE_DIR/web.new && rm -rf $REMOTE_DIR/web.old && if [ -d $REMOTE_DIR/web ]; then mv $REMOTE_DIR/web $REMOTE_DIR/web.old; fi && mv $REMOTE_DIR/web.new $REMOTE_DIR/web; rm -f /tmp/maam-web.tgz /tmp/maam-server"

if remote "systemctl cat maam >/dev/null 2>&1"; then
  echo "==> restart service"
  remote "systemctl restart maam && sleep 2 && systemctl is-active maam"
else
  echo "!! systemd unit 'maam' not installed on remote (see deploy/maam.service)"
fi

if [ -n "$DOMAIN" ]; then
  echo "==> verify public https://$DOMAIN/healthz"
  curl -fsS -m 15 "https://$DOMAIN/healthz" && echo
fi
echo "==> done (backup: /root/maam-backup-$STAMP.tgz)"
