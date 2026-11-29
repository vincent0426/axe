mkdir -p /ws
/k/axed --root-dir /ws --log-format text --listen-host 127.0.0.1 2>/tmp/k.log &
sleep 2
K=/k/axectl
id=$($K run -- sh -c "echo hi; sleep 0.5; echo bye"); sleep 0.2; echo "logs: $($K logs $id)"; sleep 0.6; echo "reattach from 3: $($K attach --from 3 $id) exit=$?"
echo "pty: $($K exec -t -- sh -c 'tty; stty size' | tr '\r\n' '  ')"
$K run --memory 20000000 --timeout 300ms -- sleep 5 >/dev/null; sleep 1; $K ps | tail -1
curl -s -X PUT --data-binary x "localhost:8080/v1/files/a/b.txt" -w "put %{http_code}\n"; curl -s localhost:8080/v1/files/a/b.txt; echo
$K watch -r . > /tmp/w & sleep 0.5; touch /ws/zz; curl -s -X PUT --data-binary y localhost:8080/v1/files/up.txt; sleep 0.8; echo "watch:"; cat /tmp/w
ln -s /etc /ws/esc; curl -s localhost:8080/v1/files/esc/passwd -w " %{http_code}\n"
$K run -- sh -c 'sleep 30 & sleep 30 & wait' >/dev/null; sleep 0.3; $K rm -f $( $K ps | awk '/sleep 30 & sleep/{print $1}'); sleep 0.3; echo "leftover sleeps: $(pgrep -c sleep)"
