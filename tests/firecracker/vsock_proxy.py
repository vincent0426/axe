"""Exposes a Firecracker guest's vsock port as a host Unix socket.

Firecracker maps guest vsock to a host Unix socket: a host client connects,
writes "CONNECT <port>\\n" and reads "OK <n>\\n" before the stream is spliced
to the guest listener. This proxy performs that handshake for each client, so
ordinary clients such as axectl can dial unix://LISTEN.

    python3 vsock_proxy.py LISTEN FIRECRACKER_UDS PORT
"""

import os
import socket
import sys
import threading


def pump(src, dst):
    try:
        while data := src.recv(1 << 16):
            dst.sendall(data)
    except OSError:
        pass
    try:
        dst.shutdown(socket.SHUT_WR)
    except OSError:
        pass


def serve(client, uds, port):
    guest = socket.socket(socket.AF_UNIX)
    try:
        guest.connect(uds)
        guest.sendall(f"CONNECT {port}\n".encode())
        reply = b""
        while not reply.endswith(b"\n"):
            b = guest.recv(1)
            if not b:
                raise OSError("guest closed during handshake")
            reply += b
        if not reply.startswith(b"OK "):
            raise OSError(f"handshake refused: {reply!r}")
    except OSError as e:
        print(f"vsock_proxy: {e}", file=sys.stderr)
        client.close()
        guest.close()
        return
    t = threading.Thread(target=pump, args=(guest, client), daemon=True)
    t.start()
    pump(client, guest)
    t.join()
    client.close()
    guest.close()


def main():
    listen, uds, port = sys.argv[1], sys.argv[2], int(sys.argv[3])
    if os.path.exists(listen):
        os.unlink(listen)
    server = socket.socket(socket.AF_UNIX)
    server.bind(listen)
    server.listen(64)
    while True:
        client, _ = server.accept()
        threading.Thread(target=serve, args=(client, uds, port), daemon=True).start()


if __name__ == "__main__":
    main()
