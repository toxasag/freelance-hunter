#!/usr/bin/env bash
# Freelance Hunter Healthcheck Watchdog
# Checks local endpoint and restarts freelance-hunter.service if unresponsive.

LOG_FILE="/home/vibeforge/projects/freelance-hunter/logs/watchdog.log"
ENDPOINT="http://127.0.0.1:5601/health"
MAX_ATTEMPTS=3

log() {
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] $1" >> "$LOG_FILE"
}

check_health() {
  local code
  code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 5 "$ENDPOINT" 2>/dev/null || echo "000")
  [[ "$code" == "200" ]]
}

# Retry loop
success=0
for ((i=1; i<=MAX_ATTEMPTS; i++)); do
  if check_health; then
    success=1
    break
  fi
  sleep 2
done

restart_service() {
  if [[ "$(id -u)" -eq 0 ]]; then
    systemctl restart freelance-hunter.service
  elif sudo -n systemctl restart freelance-hunter.service 2>/dev/null; then
    true
  elif ssh -o BatchMode=yes root@127.0.0.1 "systemctl restart freelance-hunter.service" 2>/dev/null; then
    true
  fi
}

if [[ $success -eq 0 ]]; then
  log "WARNING: Healthcheck failed $MAX_ATTEMPTS consecutive times. Triggering restart of freelance-hunter.service..."
  restart_service
  sleep 3
  if check_health; then
    log "RECOVERY: freelance-hunter.service restarted successfully and is healthy."
  else
    log "ERROR: freelance-hunter.service restart did not restore health!"
  fi
fi
