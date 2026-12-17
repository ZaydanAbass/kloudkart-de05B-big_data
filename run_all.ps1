# Starts everything in the order it must start. Run from the project folder.
# Passwords come from .env via docker compose; none appears here.
docker compose up -d --build
docker compose exec -d spark sh -c "mkdir -p /opt/kloudkart/checkpoints/logs; spark-submit /opt/kloudkart/jobs/stream_events.py >> /opt/kloudkart/checkpoints/logs/stream.log 2>&1"
Start-Sleep -Seconds 60   # let the job create its tables before the alert and housekeeping read them
docker compose exec -d spark sh -c "python3 /opt/kloudkart/jobs/freshness_alert.py >> /opt/kloudkart/checkpoints/logs/alert.log 2>&1"
docker compose exec -d spark sh -c "python3 /opt/kloudkart/jobs/archive_processed.py >> /opt/kloudkart/checkpoints/logs/archive.log 2>&1"
docker compose exec spark python3 /opt/kloudkart/jobs/status.py
# Then start the feed:  python event_generator.py --cohort cohort_1 --out ./landing   (from the host; see README and runbook)

