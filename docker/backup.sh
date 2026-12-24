#!/bin/sh
# Saves the database every day, and deletes the copies older than BACKUP_DAYS.
set -eu
umask 077

while true; do
	file="/backups/ticketing-$(date -u +%Y%m%dT%H%M%SZ).dump"
	# With its final name only when it is complete, so a broken copy is never mistaken for a good one.
	if pg_dump --format=custom --file="$file.partial" && mv "$file.partial" "$file"; then
		echo "saved $file"
		find /backups -name 'ticketing-*.dump' -mtime "+$BACKUP_DAYS" -delete
		sleep 86400
	else
		rm -f "$file.partial"
		echo "the backup failed, trying again in 5 minutes" >&2
		sleep 300
	fi
done
