#!/bin/sh
# Run from the deployment root, with the private replay environment loaded.
set -eu
umask 077
: "${FIN_DATABASE_URL:?load the replay environment}"
parent=${FIN_BACKUP_DIR:-var/replay/backups}
mkdir -p "$parent"
# BackupReplay refuses to overwrite a previous bundle.
exec bin/fin-agent -config "${FIN_REPLAY_CONFIG:-deploy/replay.json}" backup-replay "$parent/$(date -u +%Y-%m-%dT%H%M%SZ)"
