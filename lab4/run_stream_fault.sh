#!/bin/zsh
.venv/bin/python lab4/produce.py events > lab4/stream_fault_producer.log 2>&1 &
producer=$!
triggered=0
for i in {1..100}; do
  if grep -q '^COMMITTED 0 SESSION_STARTED 60' lab4/stream_fault_producer.log; then
    if kill -0 "$producer" 2>/dev/null && ps -p 94793 -o command= | grep -q 'ChargingStreams'; then
      if kill -9 94793; then
        triggered=1
        echo "Killed ChargingStreams PID 94793 after first producer commit"
      fi
    fi
    break
  fi
  if ! kill -0 "$producer" 2>/dev/null; then break; fi
  sleep 0.1
done
wait "$producer"
rc=$?
echo "producer exit=$rc, trigger=$triggered"
cat lab4/stream_fault_producer.log
[[ $rc -eq 0 && $triggered -eq 1 ]]
