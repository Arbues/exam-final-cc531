#!/usr/bin/env python3
"""Proxy TCP mínimo (una hebra por conexión) para publicar el Hive Metastore
del nodo único en 127.0.2.11:9083.

Por qué existe: el CLI `hive --service metastore` de Hive 3.1.3 ata el socket
thrift a 0.0.0.0 de forma fija (HiveMetaStore.startMetaStore: si no hay
Kerberos, SecurityUtils.getServerSocket("0.0.0.0", port)); no existe la
propiedad metastore.thrift.bind.host en esa versión. Como 0.0.0.0:9083 ya lo
ocupa el metastore del clúster, el JVM del nodo1 escucha en 9084 y este proxy
publica 127.0.2.11:9083 -> 127.0.0.1:9084. El protocolo thrift es binario
puro: un proxy TCP transparente no altera nada.

uso: thrift_proxy.py <host_escucha> <puerto_escucha> <host_destino> <puerto_destino>
"""
import socket
import sys
import threading

BUFSIZE = 65536


def pump(src: socket.socket, dst: socket.socket) -> None:
    try:
        while True:
            data = src.recv(BUFSIZE)
            if not data:
                break
            dst.sendall(data)
    except OSError:
        pass
    finally:
        for s in (src, dst):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                s.close()
            except OSError:
                pass


def main() -> int:
    if len(sys.argv) != 5:
        print(__doc__)
        return 2
    listen_host, listen_port, target_host, target_port = sys.argv[1], int(sys.argv[2]), sys.argv[3], int(sys.argv[4])

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((listen_host, listen_port))
    srv.listen(128)
    print(f"proxy escuchando en {listen_host}:{listen_port} -> {target_host}:{target_port}", flush=True)

    while True:
        client, addr = srv.accept()
        try:
            upstream = socket.create_connection((target_host, target_port), timeout=30)
            upstream.settimeout(None)
        except OSError as exc:
            print(f"no se pudo conectar al destino: {exc}", flush=True)
            client.close()
            continue
        threading.Thread(target=pump, args=(client, upstream), daemon=True).start()
        threading.Thread(target=pump, args=(upstream, client), daemon=True).start()


if __name__ == "__main__":
    sys.exit(main())
